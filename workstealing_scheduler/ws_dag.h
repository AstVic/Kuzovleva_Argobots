#pragma once

#include <stddef.h>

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

#ifdef __cplusplus
}
#endif
