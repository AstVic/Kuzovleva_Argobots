/* Реализация программного интерфейса ws_parallel.h на задачах OpenMP.
 *
 * Нужна для сравнения: та же программа и то же разбиение на задачи, что у рантайма,
 * но задачи исполняет рантайм OpenMP (libgomp, LLVM OpenMP или BOLT).
 * Разбиение совпадает с режимом randws рантайма: цикл делится пополам рекурсивно
 * до куска ceil(n / 8P) итераций, правая половина - задача OpenMP, левая выполняется
 * на месте; редукция - 8P блоков с объединением по порядку; задачи группы создаются
 * в ws_group_wait в порядке добавления. Оценки стоимости и подсказки не используются.
 * Вызов вне параллельной области открывает её (parallel + single), вызов изнутри
 * задачи только создаёт задачи. Число потоков - аргумент ws_init, WS_NUM_THREADS
 * или OMP_NUM_THREADS. */
#include "ws_parallel.h"

#include <omp.h>
#include <stdlib.h>
#include <string.h>

static int g_workers = 1;

/* Задача группы: функция и её аргумент. */
typedef struct {
    void (*fn)(void *);
    void *arg;
} ws_omp_item;

/* Группа: задачи, добавленные с прошлого ожидания. */
struct ws_group {
    ws_omp_item *items;
    size_t count;
    size_t capacity;
};

/* Аргумент редукции: диапазон, число блоков и частичные результаты блоков. */
typedef struct {
    long lo;
    long n;
    long blocks;
    size_t elem_size;
    ws_reduce_body body;
    void *arg;
    char *partials;
} ws_omp_reduce;

/* Задаёт число потоков OpenMP; 0 - WS_NUM_THREADS, иначе значение OMP_NUM_THREADS. */
int ws_init(int num_workers)
{
    const char *env = getenv("WS_NUM_THREADS");
    if (num_workers <= 0 && env && atoi(env) > 0) num_workers = atoi(env);
    if (num_workers <= 0) num_workers = omp_get_max_threads();
    g_workers = num_workers > 0 ? num_workers : 1;
    omp_set_num_threads(g_workers);
    return 0;
}

/* Ничего не освобождает: потоки OpenMP принадлежат рантайму OpenMP. */
void ws_finalize(void)
{
}

/* Число потоков, заданное в ws_init. */
int ws_num_workers(void)
{
    return g_workers;
}

/* Размер листа по умолчанию: ceil(n / 8P), как в режиме randws рантайма. */
static long ws_omp_grain(long n)
{
    long parts = 8L * g_workers;
    long g = (n + parts - 1) / parts;
    return g > 0 ? g : 1;
}

/* Рекурсивное деление [lo, hi): правая половина - задача OpenMP, левая - на месте. */
static void ws_omp_run(long lo, long hi, long grain, ws_range_body body, void *arg)
{
    long mid;
    if (hi - lo <= grain || hi - lo <= 1) {
        body(lo, hi, arg);
        return;
    }
    mid = lo + (hi - lo) / 2;
    #pragma omp task untied firstprivate(mid, hi, grain, body, arg)
    ws_omp_run(mid, hi, grain, body, arg);
    ws_omp_run(lo, mid, grain, body, arg);
    #pragma omp taskwait
}

/* Цикл с заданным листом: вне параллельной области открывает её. */
static void ws_omp_for(long lo, long hi, long grain, ws_range_body body, void *arg)
{
    if (hi <= lo) return;
    if (hi - lo == 1) {
        body(lo, hi, arg);
        return;
    }
    if (omp_get_level() > 0) {
        ws_omp_run(lo, hi, grain, body, arg);
        return;
    }
    #pragma omp parallel
    {
        #pragma omp single
        ws_omp_run(lo, hi, grain, body, arg);
    }
}

/* Параллельный цикл с листом ceil(n / 8P). */
void ws_parallel_for(long lo, long hi, ws_range_body body, void *arg)
{
    ws_omp_for(lo, hi, ws_omp_grain(hi - lo), body, arg);
}

/* Параллельный цикл с заданным листом. */
void ws_parallel_for_grain(long lo, long hi, long grain, ws_range_body body, void *arg)
{
    ws_omp_for(lo, hi, grain > 0 ? grain : 1, body, arg);
}

/* Функция стоимости не используется: деление по числу итераций, как в режиме randws. */
void ws_parallel_for_cost(long lo, long hi, ws_range_body body, void *arg, ws_range_cost cost,
                          void *cost_arg)
{
    (void)cost;
    (void)cost_arg;
    ws_parallel_for(lo, hi, body, arg);
}

/* Блоки [b0, b1) редукции: каждый блок пишет свой частичный результат. */
static void ws_omp_reduce_blocks(long b0, long b1, void *p)
{
    ws_omp_reduce *r = (ws_omp_reduce *)p;
    for (long b = b0; b < b1; b++) {
        long lo = r->lo + r->n * b / r->blocks;
        long hi = r->lo + r->n * (b + 1) / r->blocks;
        r->body(lo, hi, r->partials + (size_t)b * r->elem_size, r->arg);
    }
}

/* Редукция по 8P блокам; частичные результаты объединяются по порядку блоков. */
void ws_parallel_reduce(long lo, long hi, size_t elem_size, const void *identity,
                        ws_reduce_body body, ws_reduce_combine combine, void *result, void *arg)
{
    ws_omp_reduce r;
    long n = hi - lo;
    memcpy(result, identity, elem_size);
    if (n <= 0) return;
    r.lo = lo;
    r.n = n;
    r.blocks = 8L * g_workers;
    if (r.blocks > n) r.blocks = n;
    r.elem_size = elem_size;
    r.body = body;
    r.arg = arg;
    r.partials = (char *)malloc((size_t)r.blocks * elem_size);
    if (!r.partials) {
        char *tmp = (char *)malloc(elem_size);
        memcpy(tmp, identity, elem_size);
        body(lo, hi, tmp, arg);
        combine(result, tmp, arg);
        free(tmp);
        return;
    }
    for (long b = 0; b < r.blocks; b++) {
        memcpy(r.partials + (size_t)b * elem_size, identity, elem_size);
    }
    ws_omp_for(0, r.blocks, 1, ws_omp_reduce_blocks, &r);
    for (long b = 0; b < r.blocks; b++) {
        combine(result, r.partials + (size_t)b * elem_size, arg);
    }
    free(r.partials);
}

/* Создаёт пустую группу задач. */
ws_group *ws_group_create(void)
{
    return (ws_group *)calloc(1, sizeof(ws_group));
}

/* Запоминает задачу; задачи создаются в ws_group_wait. Подсказка не используется.
 * Если памяти не хватило, задача выполняется сразу. */
int ws_group_spawn(ws_group *group, void (*fn)(void *), void *arg, long long hint)
{
    (void)hint;
    if (!group || !fn) return -1;
    if (group->count == group->capacity) {
        size_t cap = group->capacity ? group->capacity * 2 : 16;
        ws_omp_item *grown = (ws_omp_item *)realloc(group->items, cap * sizeof(*grown));
        if (!grown) {
            fn(arg);
            return 0;
        }
        group->items = grown;
        group->capacity = cap;
    }
    group->items[group->count].fn = fn;
    group->items[group->count].arg = arg;
    group->count++;
    return 0;
}

/* Создаёт задачи группы в порядке добавления и ждёт их. */
static void ws_omp_group_run(ws_group *group)
{
    for (size_t i = 0; i < group->count; i++) {
        void (*fn)(void *) = group->items[i].fn;
        void *arg = group->items[i].arg;
        #pragma omp task untied firstprivate(fn, arg)
        fn(arg);
    }
    #pragma omp taskwait
}

/* Ждёт все задачи группы; после возврата группу можно использовать снова. */
void ws_group_wait(ws_group *group)
{
    if (!group || group->count == 0) return;
    if (omp_get_level() > 0) {
        ws_omp_group_run(group);
    } else {
        #pragma omp parallel
        {
            #pragma omp single
            ws_omp_group_run(group);
        }
    }
    group->count = 0;
}

/* Ждёт задачи и освобождает группу. */
void ws_group_free(ws_group *group)
{
    if (!group) return;
    ws_group_wait(group);
    free(group->items);
    free(group);
}

/* Оценок стоимости в этой реализации нет. */
int ws_task_cost_enabled(void)
{
    return 0;
}

/* Оценок стоимости в этой реализации нет: точность не накапливается. */
void ws_task_cost_accuracy(double *abs_err, double *work, long long *count)
{
    *abs_err = 0.0;
    *work = 0.0;
    *count = 0;
}
