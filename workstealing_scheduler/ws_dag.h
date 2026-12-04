#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct ws_dag ws_dag;
typedef size_t ws_dag_id;

typedef enum {
    WS_DAG_OK = 0,
    WS_DAG_INVALID,
    WS_DAG_NOMEM,
    WS_DAG_CYCLE,
    WS_DAG_RUNTIME
} ws_dag_status;

/* Один владелец строит, запускает и освобождает граф. Вызовы с одним графом
 * не перекрываются. Тела задач и их аргументы должны жить до возврата ws_dag_run. */
ws_dag *ws_dag_create(void);
void ws_dag_free(ws_dag *graph);

/* Возвращает стабильный для этого графа id через out. hint задаётся в единицах
 * работы программы, как для ws_group_spawn; 0 означает отсутствие подсказки. */
ws_dag_status ws_dag_add_task(ws_dag *graph, void (*body)(void *), void *arg,
                             long long hint, ws_dag_id *out);

/* Задача after начинает работу после завершения before и видит её записи.
 * Конфликтующие обращения к общей памяти необходимо упорядочить рёбрами. */
ws_dag_status ws_dag_add_edge(ws_dag *graph, ws_dag_id before, ws_dag_id after);

/* Проверяет граф на циклы до исполнения тел, затем выполняет его и ждёт завершения всех вершин.
 * Вызывается из ULT активного ws-рантайма. Граф можно выполнить повторно.
 * При ошибке запуска работа уже поставленных вершин завершается до возврата. */
ws_dag_status ws_dag_run(ws_dag *graph);

typedef enum {
    WS_DAG_FIFO,
    WS_DAG_PATH_LENGTH,
    WS_DAG_PATH_COST
} ws_dag_policy;

/* Сравнивает очереди готовых вершин с одинаковым лимитом выданных ULT.
 * PATH_COST складывает подсказки в единицах работы, 0 получает вес 1.
 * В обоих приоритетных режимах равные приоритеты обслуживаются в порядке готовности. */
ws_dag_status ws_dag_run_ordered(ws_dag *graph, ws_dag_policy policy);

/* Суммы времени в наносекундах. Ожидания разных ULT могут перекрываться.
 * Время выдачи ULT входит во время под мьютексом в режиме WS_DAG_SPAWN_LOCKED. */
typedef struct {
    uint64_t lock_calls;
    uint64_t lock_wait_ns;
    uint64_t lock_wait_max_ns;
    uint64_t lock_hold_ns;
    uint64_t spawn_calls;
    uint64_t spawn_ns;
    uint64_t spawn_max_ns;
} ws_dag_profile;

/* Выполняет тот же граф, заполняя profile заново для каждого запуска.
 * NULL соответствует обычному запуску без считывания часов. */
ws_dag_status ws_dag_run_ordered_profiled(ws_dag *graph, ws_dag_policy policy,
                                         ws_dag_profile *profile);

typedef enum {
    WS_DAG_SPAWN_LOCKED,
    WS_DAG_SPAWN_UNLOCKED
} ws_dag_spawn_mode;

/* Выбирает режим выдачи ULT. В UNLOCKED очередь выбирает вершины и резервирует
 * слоты под мьютексом. Публикация разных пачек в пулах может перекрываться.
 * При ошибке функция ждёт окончания уже начатой выдачи и выданных ULT.
 * NULL отключает замеры. Другие ordered-вызовы используют LOCKED. */
ws_dag_status ws_dag_run_ordered_with_spawn(ws_dag *graph, ws_dag_policy policy,
                                           ws_dag_spawn_mode mode, ws_dag_profile *profile);

#ifdef __cplusplus
}
#endif
