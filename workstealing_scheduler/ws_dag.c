#include "ws_dag.h"
#include "ws_runtime.h"

#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>

typedef struct {
    ws_dag_id successor;
    size_t next;
} ws_dag_edge;

typedef struct {
    ws_dag *graph;
    void (*body)(void *);
    void *arg;
    long long hint;
    size_t first_edge;
    size_t predecessors;
    atomic_size_t remaining;
    ws_ready_meta meta;
} ws_dag_vertex;

typedef struct {
    ABT_mutex lock;
    ws_dag_id *heap;
    size_t *arrival;
    uint64_t *priority;
    size_t size;
    size_t issued;
    size_t active;
    int workers;
    int rank;
    int failed;
} ws_dag_dispatch;

struct ws_dag {
    ws_dag_vertex *vertices;
    size_t count;
    size_t vertex_capacity;
    ws_dag_edge *edges;
    size_t edge_count;
    size_t edge_capacity;
    atomic_size_t active;
    atomic_int failed;
    ABT_eventual finished;
    ws_dag_dispatch *dispatch;
};

ws_dag *ws_dag_create(void)
{
    return calloc(1, sizeof(ws_dag));
}

void ws_dag_free(ws_dag *graph)
{
    if (!graph) return;
    free(graph->edges);
    free(graph->vertices);
    free(graph);
}

static void *grow(void *items, size_t *capacity, size_t item_size)
{
    if (*capacity > SIZE_MAX / 2) return NULL;
    size_t next = *capacity ? *capacity * 2 : 16;
    if (next > SIZE_MAX / item_size) return NULL;
    void *larger = realloc(items, next * item_size);
    if (larger) *capacity = next;
    return larger;
}

ws_dag_status ws_dag_add_task(ws_dag *graph, void (*body)(void *), void *arg,
                             long long hint, ws_dag_id *out)
{
    if (!graph || !body || !out || hint < 0) return WS_DAG_INVALID;
    if (graph->count == graph->vertex_capacity) {
        ws_dag_vertex *larger = grow(graph->vertices, &graph->vertex_capacity,
                                    sizeof(*larger));
        if (!larger) return WS_DAG_NOMEM;
        graph->vertices = larger;
    }
    ws_dag_vertex *vertex = &graph->vertices[graph->count];
    vertex->graph = graph;
    vertex->body = body;
    vertex->arg = arg;
    vertex->hint = hint;
    vertex->first_edge = SIZE_MAX;
    vertex->predecessors = 0;
    *out = graph->count++;
    return WS_DAG_OK;
}

ws_dag_status ws_dag_add_edge(ws_dag *graph, ws_dag_id before, ws_dag_id after)
{
    if (!graph || before >= graph->count || after >= graph->count) return WS_DAG_INVALID;
    if (before == after) return WS_DAG_CYCLE;
    if (graph->edge_count == graph->edge_capacity) {
        ws_dag_edge *larger = grow(graph->edges, &graph->edge_capacity, sizeof(*larger));
        if (!larger) return WS_DAG_NOMEM;
        graph->edges = larger;
    }
    ws_dag_vertex *source = &graph->vertices[before];
    size_t index = graph->edge_count++;
    graph->edges[index] = (ws_dag_edge){after, source->first_edge};
    source->first_edge = index;
    graph->vertices[after].predecessors++;
    return WS_DAG_OK;
}

static ws_dag_status topological_order(const ws_dag *graph, size_t **storage)
{
    size_t n = graph->count;
    if (n > SIZE_MAX / sizeof(size_t) / 2) return WS_DAG_NOMEM;
    size_t *counts = malloc(2 * n * sizeof(*counts));
    if (!counts) return WS_DAG_NOMEM;
    ws_dag_id *ready = counts + n;
    size_t end = 0;
    for (size_t i = 0; i < n; ++i) {
        counts[i] = graph->vertices[i].predecessors;
        if (!counts[i]) ready[end++] = i;
    }
    for (size_t i = 0; i < end; ++i) {
        size_t edge = graph->vertices[ready[i]].first_edge;
        for (; edge != SIZE_MAX; edge = graph->edges[edge].next) {
            ws_dag_id next = graph->edges[edge].successor;
            if (--counts[next] == 0) ready[end++] = next;
        }
    }
    if (end != n || !storage) free(counts);
    else *storage = counts;
    return end == n ? WS_DAG_OK : WS_DAG_CYCLE;
}

/* active включает текущих производителей задач и создателя корневых вершин.
 * Поэтому ноль возможен только после завершения всех попыток поставить ULT. */
static void producer_done(ws_dag *graph)
{
    if (atomic_fetch_sub_explicit(&graph->active, 1, memory_order_acq_rel) == 1) {
        ABT_eventual_set(graph->finished, NULL, 0);
    }
}

static void compute_vertex(void *arg)
{
    ws_dag_vertex *vertex = arg;
    vertex->body(vertex->arg);
}

static void complete_vertex(void *arg);

static void set_metadata(ws_dag_vertex *vertex)
{
    vertex->meta = (ws_ready_meta){
        .task = {
            .fn = compute_vertex,
            .arg = vertex,
            .hint = vertex->hint,
            .key = (const void *)vertex->body
        },
        .finish = complete_vertex
    };
}

static void submit(ws_dag_vertex *vertex)
{
    ws_dag *graph = vertex->graph;
    if (atomic_load_explicit(&graph->failed, memory_order_acquire)) return;
    atomic_fetch_add_explicit(&graph->active, 1, memory_order_relaxed);
    set_metadata(vertex);
    if (ws_runtime_spawn_ready(&vertex->meta) != ABT_SUCCESS) {
        atomic_store_explicit(&graph->failed, 1, memory_order_release);
        producer_done(graph);
    }
}

static int before(const ws_dag_dispatch *d, ws_dag_id a, ws_dag_id b)
{
    if (d->priority[a] != d->priority[b]) return d->priority[a] > d->priority[b];
    return d->arrival[a] < d->arrival[b];
}

static void push_ready(ws_dag_dispatch *d, ws_dag_id id)
{
    d->arrival[id] = d->issued++;
    size_t at = d->size++;
    while (at && before(d, id, d->heap[(at - 1) / 2])) {
        d->heap[at] = d->heap[(at - 1) / 2];
        at = (at - 1) / 2;
    }
    d->heap[at] = id;
}

static ws_dag_id pop_ready(ws_dag_dispatch *d)
{
    ws_dag_id first = d->heap[0];
    ws_dag_id last = d->heap[--d->size];
    size_t at = 0;
    while (2 * at + 1 < d->size) {
        size_t child = 2 * at + 1;
        if (child + 1 < d->size && before(d, d->heap[child + 1], d->heap[child])) ++child;
        if (!before(d, d->heap[child], last)) break;
        d->heap[at] = d->heap[child];
        at = child;
    }
    if (d->size) d->heap[at] = last;
    return first;
}

/* Вызывается под мьютексом. При отказе перестаёт выдавать вершины,
 * а уже выданные завершаются и разблокируют ожидающий ULT. */
static void dispatch_ready(ws_dag *graph, ws_dag_dispatch *d)
{
    while (!d->failed && d->size && d->active < (size_t)d->workers) {
        ws_dag_vertex *next = &graph->vertices[pop_ready(d)];
        set_metadata(next);
        if (ws_runtime_spawn_ready_to(d->rank, &next->meta) != ABT_SUCCESS) {
            d->failed = 1;
            return;
        }
        ++d->active;
        d->rank = (d->rank + 1) % d->workers;
    }
}

static void complete_ordered(ws_dag_vertex *vertex)
{
    ws_dag *graph = vertex->graph;
    ws_dag_dispatch *d = graph->dispatch;
    ABT_mutex_lock(d->lock);
    --d->active;
    if (!d->failed) {
        for (size_t e = vertex->first_edge; e != SIZE_MAX; e = graph->edges[e].next) {
            ws_dag_id id = graph->edges[e].successor;
            if (atomic_fetch_sub_explicit(&graph->vertices[id].remaining, 1,
                                          memory_order_relaxed) == 1) push_ready(d, id);
        }
        dispatch_ready(graph, d);
    }
    int done = d->active == 0;
    ABT_eventual finished = graph->finished;
    ABT_mutex_unlock(d->lock);
    if (done) ABT_eventual_set(finished, NULL, 0);
}

/* RMW на счётчике образуют цепочку happens-before. Последний производитель
 * публикует в пуле вершину вместе с записями всех её предшественников. */
static void complete_vertex(void *arg)
{
    ws_dag_vertex *vertex = arg;
    ws_dag *graph = vertex->graph;
    if (graph->dispatch) {
        complete_ordered(vertex);
        return;
    }
    for (size_t e = vertex->first_edge; e != SIZE_MAX; e = graph->edges[e].next) {
        ws_dag_vertex *next = &graph->vertices[graph->edges[e].successor];
        if (atomic_fetch_sub_explicit(&next->remaining, 1, memory_order_acq_rel) == 1) {
            submit(next);
        }
    }
    producer_done(graph);
}

static int can_run(void)
{
    ABT_unit_type type;
    return ws_runtime_self_rank() >= 0 && ABT_self_get_type(&type) == ABT_SUCCESS &&
           type == ABT_UNIT_TYPE_THREAD;
}

static void reset_dependencies(ws_dag *graph)
{
    for (size_t i = 0; i < graph->count; ++i) {
        ws_dag_vertex *vertex = &graph->vertices[i];
        atomic_init(&vertex->remaining, vertex->predecessors);
    }
}

static void wait_for_graph(ws_dag *graph)
{
    long long start = ws_task_wait_begin();
    ABT_eventual_wait(graph->finished, NULL);
    ws_task_wait_end(start);
    ABT_eventual_free(&graph->finished);
}

ws_dag_status ws_dag_run(ws_dag *graph)
{
    if (!graph) return WS_DAG_INVALID;
    if (!graph->count) return WS_DAG_OK;
    if (!can_run()) return WS_DAG_RUNTIME;
    ws_dag_status status = topological_order(graph, NULL);
    if (status != WS_DAG_OK) return status;
    if (ABT_eventual_create(0, &graph->finished) != ABT_SUCCESS) return WS_DAG_RUNTIME;
    atomic_init(&graph->active, 1);
    atomic_init(&graph->failed, 0);
    reset_dependencies(graph);
    for (size_t i = 0; i < graph->count; ++i) {
        if (!graph->vertices[i].predecessors) submit(&graph->vertices[i]);
    }
    producer_done(graph);

    wait_for_graph(graph);
    return atomic_load_explicit(&graph->failed, memory_order_acquire) ? WS_DAG_RUNTIME : WS_DAG_OK;
}

static void set_priorities(const ws_dag *graph, const ws_dag_id *order,
                           ws_dag_policy policy, uint64_t *priority)
{
    if (policy == WS_DAG_FIFO) return;
    for (size_t i = graph->count; i-- > 0;) {
        ws_dag_id id = order[i];
        const ws_dag_vertex *vertex = &graph->vertices[id];
        uint64_t own = policy == WS_DAG_PATH_COST && vertex->hint > 0 ? (uint64_t)vertex->hint : 1;
        uint64_t tail = 0;
        for (size_t e = vertex->first_edge; e != SIZE_MAX; e = graph->edges[e].next) {
            uint64_t next = priority[graph->edges[e].successor];
            if (next > tail) tail = next;
        }
        priority[id] = UINT64_MAX - tail < own ? UINT64_MAX : own + tail;
    }
}

ws_dag_status ws_dag_run_ordered(ws_dag *graph, ws_dag_policy policy)
{
    if (!graph || (policy != WS_DAG_FIFO && policy != WS_DAG_PATH_LENGTH &&
                   policy != WS_DAG_PATH_COST)) return WS_DAG_INVALID;
    if (!graph->count) return WS_DAG_OK;
    if (!can_run()) return WS_DAG_RUNTIME;

    size_t *storage;
    ws_dag_status status = topological_order(graph, &storage);
    if (status != WS_DAG_OK) return status;
    ws_dag_dispatch d = {
        .arrival = storage,
        .heap = storage + graph->count,
        .priority = calloc(graph->count, sizeof(uint64_t)),
        .workers = ws_runtime_num_workers()
    };
    if (!d.priority) {
        free(storage);
        return WS_DAG_NOMEM;
    }
    set_priorities(graph, d.heap, policy, d.priority);
    if (ABT_mutex_create(&d.lock) != ABT_SUCCESS) {
        status = WS_DAG_RUNTIME;
        goto cleanup;
    }
    if (ABT_eventual_create(0, &graph->finished) != ABT_SUCCESS) {
        ABT_mutex_free(&d.lock);
        status = WS_DAG_RUNTIME;
        goto cleanup;
    }
    reset_dependencies(graph);
    graph->dispatch = &d;
    for (size_t i = 0; i < graph->count; ++i) {
        if (!graph->vertices[i].predecessors) push_ready(&d, i);
    }
    ABT_mutex_lock(d.lock);
    dispatch_ready(graph, &d);
    int done = d.active == 0;
    ABT_mutex_unlock(d.lock);
    if (done) ABT_eventual_set(graph->finished, NULL, 0);
    wait_for_graph(graph);
    graph->dispatch = NULL;
    ABT_mutex_free(&d.lock);
    status = d.failed ? WS_DAG_RUNTIME : WS_DAG_OK;

cleanup:
    free(d.priority);
    free(storage);
    return status;
}
