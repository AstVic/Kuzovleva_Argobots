#include "ws_dag.h"
#include "ws_parallel.h"

#include <assert.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

enum { NODES = 128 };

typedef struct {
    uint64_t value;
    uint64_t seed;
    size_t count;
    const uint64_t *input[NODES];
    atomic_uint visits;
} task;

static void compute(void *arg)
{
    task *t = arg;
    atomic_fetch_add_explicit(&t->visits, 1, memory_order_relaxed);
    t->value = t->seed;
    for (size_t j = 0; j < t->count; ++j) t->value += *t->input[j] * 3;
}

static uint32_t next_random(uint32_t *state)
{
    uint32_t x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    return *state = x;
}

static void test_graph(void)
{
    task *tasks = calloc(NODES, sizeof(*tasks));
    assert(tasks);
    ws_dag *graph = ws_dag_create();
    assert(graph);
    ws_dag_id ids[NODES];
    uint64_t expected[NODES];
    uint32_t state = 1234567;
    for (size_t i = NODES; i-- > 0;) {
        tasks[i].seed = i + 1;
        atomic_init(&tasks[i].visits, 0);
        assert(ws_dag_add_task(graph, compute, &tasks[i], i + 1, &ids[i]) == WS_DAG_OK);
    }
    for (size_t i = 0; i < NODES; ++i) {
        expected[i] = tasks[i].seed;
        for (size_t j = 0; i >= 4 && j < i; ++j) {
            if (i != NODES - 1 && j != 0 && next_random(&state) % 7 != 0) continue;
            tasks[i].input[tasks[i].count++] = &tasks[j].value;
            expected[i] += expected[j] * 3;
            assert(ws_dag_add_edge(graph, ids[j], ids[i]) == WS_DAG_OK);
        }
    }
    assert(ws_dag_add_edge(graph, ids[0], ids[4]) == WS_DAG_OK);

    for (int repeat = 0; repeat < 42; ++repeat) {
        for (size_t i = 0; i < NODES; ++i) {
            tasks[i].value = 0;
            atomic_store_explicit(&tasks[i].visits, 0, memory_order_relaxed);
        }
        int variant = repeat % 7;
        ws_dag_status status;
        if (variant == 0) {
            status = ws_dag_run(graph);
        } else {
            ws_dag_policy policy = (ws_dag_policy)((variant - 1) % 3);
            ws_dag_spawn_mode mode = variant <= 3 ? WS_DAG_SPAWN_LOCKED : WS_DAG_SPAWN_UNLOCKED;
            ws_dag_profile profile;
            int profiled = repeat % 2 == 0;
            status = ws_dag_run_ordered_with_spawn(graph, policy, mode, profiled ? &profile : NULL);
            if (profiled) {
                assert(profile.lock_calls == NODES + 1);
                assert(profile.spawn_calls == NODES);
                assert(profile.lock_wait_max_ns <= profile.lock_wait_ns);
                assert(profile.spawn_max_ns <= profile.spawn_ns);
                if (mode == WS_DAG_SPAWN_LOCKED) assert(profile.spawn_ns <= profile.lock_hold_ns);
            }
        }
        assert(status == WS_DAG_OK);
        for (size_t i = 0; i < NODES; ++i) {
            assert(tasks[i].value == expected[i]);
            assert(atomic_load_explicit(&tasks[i].visits, memory_order_relaxed) == 1);
        }
    }
    assert(ws_dag_add_edge(graph, ids[4], ids[0]) == WS_DAG_OK);
    assert(ws_dag_run(graph) == WS_DAG_CYCLE);
    assert(ws_dag_run_ordered_with_spawn(graph, WS_DAG_PATH_COST,
                                         WS_DAG_SPAWN_UNLOCKED, NULL) == WS_DAG_CYCLE);
    for (size_t i = 0; i < NODES; ++i) {
        assert(atomic_load_explicit(&tasks[i].visits, memory_order_relaxed) == 1);
    }
    ws_dag_free(graph);
    free(tasks);
}

typedef struct {
    int value;
    int seen[2];
} shared_data;

static void write_first(void *arg)
{
    shared_data *data = arg;
    data->value = 17;
}

static void read_first(void *arg)
{
    shared_data *data = arg;
    data->seen[0] = data->value;
}

static void overwrite(void *arg)
{
    shared_data *data = arg;
    data->value = 31;
}

static void read_final(void *arg)
{
    shared_data *data = arg;
    data->seen[1] = data->value;
}

static void test_memory_order(void)
{
    shared_data data = {0};
    ws_dag *graph = ws_dag_create();
    assert(graph);
    ws_dag_id first, read, second, last;
    assert(ws_dag_add_task(graph, write_first, &data, 0, &first) == WS_DAG_OK);
    assert(ws_dag_add_task(graph, read_first, &data, 0, &read) == WS_DAG_OK);
    assert(ws_dag_add_task(graph, overwrite, &data, 0, &second) == WS_DAG_OK);
    assert(ws_dag_add_task(graph, read_final, &data, 0, &last) == WS_DAG_OK);
    assert(ws_dag_add_edge(graph, first, read) == WS_DAG_OK);
    assert(ws_dag_add_edge(graph, first, second) == WS_DAG_OK);
    assert(ws_dag_add_edge(graph, read, second) == WS_DAG_OK);
    assert(ws_dag_add_edge(graph, second, last) == WS_DAG_OK);
    assert(ws_dag_add_edge(graph, last, last) == WS_DAG_CYCLE);
    assert(ws_dag_add_edge(graph, last, 400) == WS_DAG_INVALID);
    assert(ws_dag_run(graph) == WS_DAG_OK);
    assert(data.seen[0] == 17 && data.seen[1] == 31);
    ws_dag_free(graph);
}

typedef struct {
    int id;
    int *order;
    int *position;
} order_task;

static void record_order(void *arg)
{
    order_task *task = arg;
    task->order[(*task->position)++] = task->id;
}

static void test_priority(void)
{
    if (ws_num_workers() != 1) return;
    ws_dag *graph = ws_dag_create();
    assert(graph);
    int order[5], position = 0;
    order_task tasks[5];
    ws_dag_id ids[5];
    for (int i = 0; i < 5; ++i) {
        tasks[i] = (order_task){i, order, &position};
        assert(ws_dag_add_task(graph, record_order, &tasks[i], i == 4 ? 100 : 1,
                               &ids[i]) == WS_DAG_OK);
    }
    assert(ws_dag_add_edge(graph, ids[1], ids[2]) == WS_DAG_OK);
    assert(ws_dag_add_edge(graph, ids[2], ids[3]) == WS_DAG_OK);
    assert(ws_dag_run_ordered(graph, WS_DAG_FIFO) == WS_DAG_OK);
    assert(position == 5 && order[0] == 0);
    position = 0;
    assert(ws_dag_run_ordered(graph, WS_DAG_PATH_LENGTH) == WS_DAG_OK);
    assert(position == 5 && order[0] == 1);
    position = 0;
    ws_dag_profile profile;
    assert(ws_dag_run_ordered_profiled(graph, WS_DAG_PATH_COST, &profile) == WS_DAG_OK);
    assert(position == 5 && order[0] == 4);
    assert(profile.lock_calls == 6 && profile.spawn_calls == 5);
    assert(profile.lock_wait_max_ns <= profile.lock_wait_ns);
    assert(profile.spawn_max_ns <= profile.spawn_ns);
    assert(profile.spawn_ns <= profile.lock_hold_ns);
    position = 0;
    assert(ws_dag_run_ordered_with_spawn(graph, WS_DAG_PATH_COST,
                                         WS_DAG_SPAWN_UNLOCKED, &profile) == WS_DAG_OK);
    assert(position == 5 && order[0] == 4);
    assert(profile.lock_calls == 6 && profile.spawn_calls == 5);
    ws_dag_free(graph);
}

int main(void)
{
    ws_dag *empty = ws_dag_create();
    assert(empty);
    assert(ws_dag_run(empty) == WS_DAG_OK);
    ws_dag_free(empty);
    assert(ws_init(0) == 0);
    test_priority();
    test_graph();
    test_memory_order();
    ws_finalize();
    puts("DAG validation succeeded.");
    return 0;
}
