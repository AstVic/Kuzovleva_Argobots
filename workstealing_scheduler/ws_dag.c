#include "ws_dag.h"
#include "ws_runtime.h"

#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <time.h>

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
    uint64_t elapsed;
    int attempted;
} ws_dag_spawn_sample;

/* active учитывает вершины до обработки их завершения. В режиме unlocked
 * в него входят зарезервированные места, а graph->active держит время жизни
 * графа до окончания публикации и работы всех выданных ULT. */
typedef struct {
    ABT_mutex lock;
    ws_dag_id *heap;
    ws_dag_id *reserved_next;
    size_t *arrival;
    uint64_t *priority;
    ws_dag_profile *profile;
    ws_dag_spawn_sample *spawn_samples;
    size_t size;
    size_t issued;
    size_t active;
    int workers;
    int rank;
    atomic_int failed;
} ws_dag_dispatch;

typedef struct {
    ws_dag_id head;
    size_t count;
    int rank;
} ws_dag_batch;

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

static uint64_t profile_now(void)
{
    struct timespec time;
    clock_gettime(CLOCK_MONOTONIC, &time);
    return (uint64_t)time.tv_sec * UINT64_C(1000000000) + (uint64_t)time.tv_nsec;
}

/* Захват возвращает начальную отметку удержания. Счётчики записываются
 * владельцем того же мьютекса, который защищает очередь. */
static uint64_t lock_dispatch(ws_dag_dispatch *d)
{
    uint64_t before = d->profile ? profile_now() : 0;
    ABT_mutex_lock(d->lock);
    if (!d->profile) return 0;
    uint64_t acquired = profile_now();
    uint64_t waited = acquired - before;
    ++d->profile->lock_calls;
    d->profile->lock_wait_ns += waited;
    if (waited > d->profile->lock_wait_max_ns) d->profile->lock_wait_max_ns = waited;
    return acquired;
}

static void unlock_dispatch(ws_dag_dispatch *d, uint64_t acquired)
{
    if (d->profile) d->profile->lock_hold_ns += profile_now() - acquired;
    ABT_mutex_unlock(d->lock);
}

static int spawn_ready(ws_dag_vertex *vertex, int rank, uint64_t *elapsed)
{
    set_metadata(vertex);
    uint64_t before = elapsed ? profile_now() : 0;
    int rc = ws_runtime_spawn_ready_to(rank, &vertex->meta);
    if (elapsed) *elapsed = profile_now() - before;
    return rc;
}

static void record_spawn(ws_dag_profile *profile, uint64_t elapsed)
{
    ++profile->spawn_calls;
    profile->spawn_ns += elapsed;
    if (elapsed > profile->spawn_max_ns) profile->spawn_max_ns = elapsed;
}

/* Вызывается под мьютексом. При отказе перестаёт выдавать вершины,
 * а уже выданные завершаются и разблокируют ожидающий ULT. */
static void dispatch_locked(ws_dag *graph, ws_dag_dispatch *d)
{
    while (d->size && d->active < (size_t)d->workers) {
        ws_dag_vertex *next = &graph->vertices[pop_ready(d)];
        uint64_t elapsed;
        int rc = spawn_ready(next, d->rank, d->profile ? &elapsed : NULL);
        if (d->profile) record_spawn(d->profile, elapsed);
        if (rc != ABT_SUCCESS) {
            atomic_store_explicit(&d->failed, 1, memory_order_relaxed);
            return;
        }
        ++d->active;
        d->rank = (d->rank + 1) % d->workers;
    }
}

/* Под мьютексом выбирает вершины и учитывает их в лимите ULT до публикации.
 * Ссылки пачки принадлежат её производителю, каждая вершина выбирается один раз. */
static ws_dag_batch reserve_ready(ws_dag *graph, ws_dag_dispatch *d)
{
    ws_dag_batch batch = {.head = SIZE_MAX, .rank = d->rank};
    ws_dag_id *tail = &batch.head;
    while (d->size && d->active < (size_t)d->workers) {
        ws_dag_id id = pop_ready(d);
        *tail = id;
        tail = &d->reserved_next[id];
        ++batch.count;
        ++d->active;
        d->rank = (d->rank + 1) % d->workers;
    }
    *tail = SIZE_MAX;
    if (batch.count) {
        atomic_fetch_add_explicit(&graph->active, batch.count, memory_order_relaxed);
    }
    return batch;
}

/* Публикует пачку вне мьютекса. Сам производитель остаётся жив до возврата
 * из этой функции, даже если выданный им ULT уже завершился на другом ES. */
static void publish_ready(ws_dag *graph, ws_dag_dispatch *d, ws_dag_batch batch)
{
    ws_dag_id id = batch.head;
    int rank = batch.rank;
    size_t pending = batch.count;
    for (; pending; --pending) {
        if (atomic_load_explicit(&d->failed, memory_order_relaxed)) break;
        ws_dag_spawn_sample *sample = d->spawn_samples ? &d->spawn_samples[id] : NULL;
        int rc = spawn_ready(&graph->vertices[id], rank, sample ? &sample->elapsed : NULL);
        if (sample) sample->attempted = 1;
        if (rc != ABT_SUCCESS) break;
        id = d->reserved_next[id];
        rank = (rank + 1) % d->workers;
    }
    if (pending) {
        uint64_t acquired = lock_dispatch(d);
        atomic_store_explicit(&d->failed, 1, memory_order_relaxed);
        d->active -= pending;
        unlock_dispatch(d, acquired);
        atomic_fetch_sub_explicit(&graph->active, pending, memory_order_acq_rel);
    }
}

/* Продолжает выдачу после обновления очереди и освобождает её мьютекс. */
static void dispatch_and_unlock(ws_dag *graph, ws_dag_dispatch *d, uint64_t acquired, int failed)
{
    if (d->reserved_next) {
        ws_dag_batch batch = {0};
        if (!failed) batch = reserve_ready(graph, d);
        unlock_dispatch(d, acquired);
        if (batch.count) publish_ready(graph, d, batch);
        producer_done(graph);
        return;
    }

    if (!failed) dispatch_locked(graph, d);
    int done = d->active == 0;
    ABT_eventual finished = graph->finished;
    unlock_dispatch(d, acquired);
    if (done) ABT_eventual_set(finished, NULL, 0);
}

static void complete_ordered(ws_dag_vertex *vertex)
{
    ws_dag *graph = vertex->graph;
    ws_dag_dispatch *d = graph->dispatch;
    uint64_t acquired = lock_dispatch(d);
    --d->active;
    int failed = atomic_load_explicit(&d->failed, memory_order_relaxed);
    if (!failed) {
        for (size_t e = vertex->first_edge; e != SIZE_MAX; e = graph->edges[e].next) {
            ws_dag_id id = graph->edges[e].successor;
            if (atomic_fetch_sub_explicit(&graph->vertices[id].remaining, 1,
                                          memory_order_relaxed) == 1) push_ready(d, id);
        }
    }
    dispatch_and_unlock(graph, d, acquired, failed);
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

ws_dag_status ws_dag_run_ordered_with_spawn(ws_dag *graph, ws_dag_policy policy,
                                           ws_dag_spawn_mode mode, ws_dag_profile *profile)
{
    if (profile) *profile = (ws_dag_profile){0};
    if (!graph || (policy != WS_DAG_FIFO && policy != WS_DAG_PATH_LENGTH &&
                   policy != WS_DAG_PATH_COST)) return WS_DAG_INVALID;
    if (mode != WS_DAG_SPAWN_LOCKED && mode != WS_DAG_SPAWN_UNLOCKED) return WS_DAG_INVALID;
    if (!graph->count) return WS_DAG_OK;
    if (!can_run()) return WS_DAG_RUNTIME;

    size_t *storage;
    ws_dag_status status = topological_order(graph, &storage);
    if (status != WS_DAG_OK) return status;
    ws_dag_dispatch d = {
        .arrival = storage,
        .heap = storage + graph->count,
        .priority = calloc(graph->count, sizeof(uint64_t)),
        .profile = profile,
        .workers = ws_runtime_num_workers()
    };
    if (mode == WS_DAG_SPAWN_UNLOCKED) {
        d.reserved_next = malloc(graph->count * sizeof(*d.reserved_next));
        if (profile) d.spawn_samples = calloc(graph->count, sizeof(*d.spawn_samples));
    }
    if (!d.priority || (mode == WS_DAG_SPAWN_UNLOCKED &&
                       (!d.reserved_next || (profile && !d.spawn_samples)))) {
        status = WS_DAG_NOMEM;
        goto cleanup;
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
    if (d.reserved_next) atomic_init(&graph->active, 1);
    graph->dispatch = &d;
    for (size_t i = 0; i < graph->count; ++i) {
        if (!graph->vertices[i].predecessors) push_ready(&d, i);
    }
    uint64_t acquired = lock_dispatch(&d);
    dispatch_and_unlock(graph, &d, acquired, 0);
    wait_for_graph(graph);
    if (d.spawn_samples) {
        for (size_t i = 0; i < graph->count; ++i) {
            if (d.spawn_samples[i].attempted) record_spawn(profile, d.spawn_samples[i].elapsed);
        }
    }
    graph->dispatch = NULL;
    ABT_mutex_free(&d.lock);
    status = atomic_load_explicit(&d.failed, memory_order_relaxed) ? WS_DAG_RUNTIME : WS_DAG_OK;

cleanup:
    free(d.spawn_samples);
    free(d.reserved_next);
    free(d.priority);
    free(storage);
    return status;
}

ws_dag_status ws_dag_run_ordered_profiled(ws_dag *graph, ws_dag_policy policy,
                                         ws_dag_profile *profile)
{
    return ws_dag_run_ordered_with_spawn(graph, policy, WS_DAG_SPAWN_LOCKED, profile);
}

ws_dag_status ws_dag_run_ordered(ws_dag *graph, ws_dag_policy policy)
{
    return ws_dag_run_ordered_profiled(graph, policy, NULL);
}
