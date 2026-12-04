/*
 * Вычислительная формула и разбиение на блоки взяты из примера stencil_barrier.c
 * библиотеки Argobots. См. COPYRIGHT в third_party/argobots.
 */
#include <limits.h>
#include <time.h>

#include "stencil_helper.h"
#include "ws_dag.h"
#include "ws_parallel.h"

typedef struct {
    int blocks_x;
    int blocks_y;
    int blocksize;
    int iterations;
    double *values[2];
} grid;

typedef struct {
    const grid *mesh;
    int x;
    int y;
    int step;
} block_task;

static void update_block(void *arg)
{
    const block_task *task = arg;
    int num_blocksX = task->mesh->blocks_x;
    int blocksize = task->mesh->blocksize;
    const double *in = task->mesh->values[task->step % 2];
    double *out = task->mesh->values[1 - task->step % 2];

    for (int y = task->y * blocksize; y < (task->y + 1) * blocksize; ++y) {
        for (int x = task->x * blocksize; x < (task->x + 1) * blocksize; ++x) {
            out[INDEX(x, y)] =
                in[INDEX(x, y)] * (1.0 / 2.0) +
                (in[INDEX(x + 1, y)] + in[INDEX(x - 1, y)] +
                 in[INDEX(x, y + 1)] + in[INDEX(x, y - 1)]) * (1.0 / 8.0);
        }
    }
}

static size_t block_id(const grid *mesh, int step, int x, int y)
{
    return ((size_t)step * mesh->blocks_y + y) * mesh->blocks_x + x;
}

static ws_dag_status add_blocks(ws_dag *graph, const grid *mesh, block_task *tasks,
                                ws_dag_id *ids)
{
    long long hint = (long long)mesh->blocksize * mesh->blocksize;
    for (int step = 0; step < mesh->iterations; ++step) {
        for (int y = 0; y < mesh->blocks_y; ++y) {
            for (int x = 0; x < mesh->blocks_x; ++x) {
                size_t index = block_id(mesh, step, x, y);
                tasks[index] = (block_task){mesh, x, y, step};
                ws_dag_status rc = ws_dag_add_task(graph, update_block, &tasks[index],
                                                  hint, &ids[index]);
                if (rc != WS_DAG_OK) return rc;
            }
        }
    }
    return WS_DAG_OK;
}

/* Для двух буферов тот же набор рёбер упорядочивает чтения нового слоя
 * и защищает старый слой от перезаписи, пока его читают соседние блоки. */
static ws_dag_status add_dependencies(ws_dag *graph, const grid *mesh, const ws_dag_id *ids)
{
    const int dx[] = {0, 1, -1, 0, 0};
    const int dy[] = {0, 0, 0, 1, -1};
    for (int step = 1; step < mesh->iterations; ++step) {
        for (int y = 0; y < mesh->blocks_y; ++y) {
            for (int x = 0; x < mesh->blocks_x; ++x) {
                size_t next = block_id(mesh, step, x, y);
                for (int neighbor = 0; neighbor < 5; ++neighbor) {
                    int nx = x + dx[neighbor], ny = y + dy[neighbor];
                    if (nx < 0 || nx >= mesh->blocks_x || ny < 0 || ny >= mesh->blocks_y)
                        continue;
                    size_t prev = block_id(mesh, step - 1, nx, ny);
                    ws_dag_status rc = ws_dag_add_edge(graph, ids[prev], ids[next]);
                    if (rc != WS_DAG_OK) return rc;
                }
            }
        }
    }
    return WS_DAG_OK;
}

static double elapsed(struct timespec start, struct timespec end)
{
    return (double)(end.tv_sec - start.tv_sec) +
           (double)(end.tv_nsec - start.tv_nsec) / 1e9;
}

int main(int argc, char **argv)
{
    grid mesh;
    int workers, verify;
    if (read_args(argc, argv, &mesh.blocks_x, &mesh.blocks_y, &mesh.blocksize,
                  &mesh.iterations, &workers, &verify) != 0) return EXIT_FAILURE;
    if (mesh.blocksize <= 0 ||
        mesh.blocks_x > (INT_MAX - 2) / mesh.blocksize ||
        mesh.blocks_y > (INT_MAX - 2) / mesh.blocksize) {
        fprintf(stderr, "Invalid stencil dimensions.\n");
        return EXIT_FAILURE;
    }
    int width = mesh.blocks_x * mesh.blocksize + 2;
    int height = mesh.blocks_y * mesh.blocksize + 2;
    if (width > INT_MAX / height || (size_t)width * height > SIZE_MAX / sizeof(double)) {
        fprintf(stderr, "Stencil dimensions exceed indexing limits.\n");
        return EXIT_FAILURE;
    }

    size_t cells = (size_t)width * height;
    size_t blocks = (size_t)mesh.blocks_x * mesh.blocks_y;
    if (mesh.iterations && blocks > SIZE_MAX / (size_t)mesh.iterations / sizeof(block_task)) {
        fprintf(stderr, "Stencil graph is too large.\n");
        return EXIT_FAILURE;
    }

    size_t count = blocks * mesh.iterations;
    ws_dag *graph = ws_dag_create();
    mesh.values[0] = malloc(cells * sizeof(double));
    mesh.values[1] = malloc(cells * sizeof(double));
    block_task *tasks = count ? malloc(count * sizeof(*tasks)) : NULL;
    ws_dag_id *ids = count ? malloc(count * sizeof(*ids)) : NULL;
    int exit_code = EXIT_FAILURE;
    if (!graph || !mesh.values[0] || !mesh.values[1] || (count && (!tasks || !ids))) {
        fprintf(stderr, "Cannot allocate stencil data.\n");
        goto cleanup;
    }
    init_values(mesh.values[0], mesh.values[1], mesh.blocks_x, mesh.blocks_y, mesh.blocksize);
    struct timespec start, built, finished;
    clock_gettime(CLOCK_MONOTONIC, &start);
    ws_dag_status rc = add_blocks(graph, &mesh, tasks, ids);
    if (rc == WS_DAG_OK) rc = add_dependencies(graph, &mesh, ids);
    clock_gettime(CLOCK_MONOTONIC, &built);
    if (rc != WS_DAG_OK) {
        fprintf(stderr, "Cannot build stencil graph (%d).\n", rc);
        goto cleanup;
    }
    if (ws_init(workers) != 0) {
        fprintf(stderr, "Cannot initialize the runtime.\n");
        goto cleanup;
    }
    rc = ws_dag_run(graph);
    ws_finalize();
    clock_gettime(CLOCK_MONOTONIC, &finished);
    if (rc != WS_DAG_OK) {
        fprintf(stderr, "Cannot execute stencil graph (%d).\n", rc);
        goto cleanup;
    }
    printf("DAG build (s): %.6f\nDAG runtime including init/finalize (s): %.6f\n",
           elapsed(start, built), elapsed(built, finished));
    if (verify) {
        int failed = validate_values(mesh.values[mesh.iterations % 2], mesh.blocks_x,
                                     mesh.blocks_y, mesh.blocksize, mesh.iterations);
        puts(failed ? "Validation failed." : "Validation succeeded.");
        if (failed) goto cleanup;
    }
    exit_code = EXIT_SUCCESS;
cleanup:
    ws_dag_free(graph);
    free(ids);
    free(tasks);
    free(mesh.values[1]);
    free(mesh.values[0]);
    return exit_code;
}
