#include "adapter_cblas_fp64.hpp"
#include "tile_generation.hpp"
#include "validate.hpp"
#include "ws_dag.h"
#include "ws_parallel.h"

#include <chrono>
#include <charconv>
#include <cstdlib>
#include <deque>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#ifdef __APPLE__
#include <Accelerate/Accelerate.h>
#endif

namespace {

constexpr ws_dag_id no_task = std::numeric_limits<ws_dag_id>::max();

enum class weight_model { type, size, flops };

weight_model parse_model(std::string_view text)
{
    if (text == "type") return weight_model::type;
    if (text == "size") return weight_model::size;
    if (text == "flops") return weight_model::flops;
    throw std::invalid_argument("Expected type, size or flops");
}

// The largest coefficient is 6 (GEMM). Check before any multiplication.
long long tile_scale(int tile, weight_model model)
{
    if (model == weight_model::type) return 1;
    if (tile > std::numeric_limits<long long>::max() / 6 / tile / tile)
        throw std::overflow_error("Tile weight overflow");
    return 1LL * tile * tile * tile;
}

struct tile_task {
    vector &out;
    const vector &left;
    const vector &right;
    int tile;
};

void ensure_single_threaded_blas()
{
#ifdef __APPLE__
    thread_local const bool ready = [] {
        if (__builtin_available(macOS 15.0, *)) {
            return BLASSetThreading(BLAS_THREADING_SINGLE_THREADED) == 0;
        }
        return true;
    }();
    if (!ready) {
        std::cerr << "Cannot configure single-threaded Accelerate BLAS\n";
        std::abort();
    }
#endif
}

void factor(void *arg)
{
    ensure_single_threaded_blas();
    auto &task = *static_cast<tile_task *>(arg);
    potrf(task.out, task.tile);
}

void solve(void *arg)
{
    ensure_single_threaded_blas();
    auto &task = *static_cast<tile_task *>(arg);
    trsm(task.left, task.out, task.tile, task.tile, Blas_trans, Blas_right);
}

void update_diagonal(void *arg)
{
    ensure_single_threaded_blas();
    auto &task = *static_cast<tile_task *>(arg);
    syrk(task.out, task.left, task.tile);
}

void update_off_diagonal(void *arg)
{
    ensure_single_threaded_blas();
    auto &task = *static_cast<tile_task *>(arg);
    gemm(task.left, task.right, task.out, task.tile, task.tile, task.tile,
         Blas_no_trans, Blas_trans);
}

void check(ws_dag_status status)
{
    if (status != WS_DAG_OK) {
        throw std::runtime_error("DAG status " + std::to_string(status));
    }
}

/* The right-looking factorization overwrites each output tile in panel
 * order. A diagonal or panel tile is read by other kernels only after
 * its final factor or solve, so tracking the last writer is sufficient. */
void build_graph(ws_dag *graph, Tiled_vector_matrix &matrix,
                 int tiles, int tile, std::deque<tile_task> &tasks, weight_model model)
{
    const long long scale = tile_scale(tile, model);
    std::vector<ws_dag_id> last_writer(matrix.size(), no_task);
    auto index = [tiles](int row, int col) {
        return static_cast<std::size_t>(row) * tiles + col;
    };
    auto add = [&](void (*body)(void *), long long coefficient, std::size_t out,
                   std::size_t left, std::size_t right) {
        tasks.push_back({matrix[out], matrix[left], matrix[right], tile});
        const long long hint = model == weight_model::size ? scale : coefficient * scale;
        ws_dag_id id;
        check(ws_dag_add_task(graph, body, &tasks.back(), hint, &id));
        if (last_writer[out] != no_task) check(ws_dag_add_edge(graph, last_writer[out], id));
        if (left != out) check(ws_dag_add_edge(graph, last_writer[left], id));
        if (right != out && right != left) check(ws_dag_add_edge(graph, last_writer[right], id));
        last_writer[out] = id;
    };

    for (int k = 0; k < tiles; ++k) {
        const auto pivot = index(k, k);
        add(factor, 1, pivot, pivot, pivot);
        for (int m = k + 1; m < tiles; ++m) {
            add(solve, 3, index(m, k), pivot, pivot);
        }
        for (int m = k + 1; m < tiles; ++m) {
            const auto panel = index(m, k);
            add(update_diagonal, 3, index(m, m), panel, panel);
            for (int n = k + 1; n < m; ++n) {
                add(update_off_diagonal, 6, index(m, n), panel, index(n, k));
            }
        }
    }
}

int positive_int(std::string_view text)
{
    int value;
    auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    if (result.ec != std::errc{} || result.ptr != text.data() + text.size() || value <= 0) {
        throw std::invalid_argument("Expected a positive integer");
    }
    return value;
}

ws_dag_policy parse_policy(std::string_view text)
{
    if (text == "fifo") return WS_DAG_FIFO;
    if (text == "path_length") return WS_DAG_PATH_LENGTH;
    if (text == "path_cost") return WS_DAG_PATH_COST;
    throw std::invalid_argument("Expected fifo, path_length or path_cost");
}

ws_dag_spawn_mode spawn_mode()
{
    const char *value = std::getenv("CHOLESKY_DAG_SPAWN");
    if (!value || std::string_view(value) == "locked") return WS_DAG_SPAWN_LOCKED;
    if (std::string_view(value) == "unlocked") return WS_DAG_SPAWN_UNLOCKED;
    throw std::invalid_argument("CHOLESKY_DAG_SPAWN must be locked or unlocked");
}

}  // namespace

int main(int argc, char **argv)
try {
    const bool batch = argc > 1 && std::string_view(argv[1]) == "--batch";
    if (batch ? argc < 7 : argc != 5) {
        std::cerr << "Usage: " << argv[0] << " N TILE ES POLICY\n"
                  << "       " << argv[0] << " --batch TILES ES POLICY MODEL TILE [TILE ...]\n";
        return 2;
    }
    const int workers = positive_int(argv[3]);
    const ws_dag_policy policy = parse_policy(argv[4]);
    const ws_dag_spawn_mode mode = spawn_mode();
    const auto model = batch ? parse_model(argv[5]) : weight_model::type;
    int tiles;
    std::vector<int> blocks;
    if (batch) {
        tiles = positive_int(argv[2]);
        for (int i = 6; i < argc; ++i) {
            const int b = positive_int(argv[i]);
            if (tiles > std::numeric_limits<int>::max() / b)
                throw std::overflow_error("Matrix dimension overflow");
            tile_scale(b, model);
            blocks.push_back(b);
        }
    } else {
        const int size = positive_int(argv[1]);
        const int tile = positive_int(argv[2]);
        if (size % tile != 0) throw std::invalid_argument("TILE must divide N");
        tiles = size / tile;
        blocks.push_back(tile);
    }

    ensure_single_threaded_blas();
    // Keep every matrix alive until all callbacks and residual checks finish.
    std::vector<Tiled_vector_matrix> matrices;
    matrices.reserve(blocks.size());
    for (int b : blocks) matrices.push_back(gen_tiled_matrix(tiles * b, tiles));
    std::deque<tile_task> tasks;
    std::unique_ptr<ws_dag, decltype(&ws_dag_free)> graph(ws_dag_create(), ws_dag_free);
    if (!graph) throw std::bad_alloc();

    using clock = std::chrono::steady_clock;
    auto started = clock::now();
    // Each call owns its last_writer table. Only the ready queue is shared.
    for (std::size_t i = 0; i < blocks.size(); ++i)
        build_graph(graph.get(), matrices[i], tiles, blocks[i], tasks, model);
    auto built = clock::now();
    if (ws_init(workers) != 0) throw std::runtime_error("Cannot initialize Argobots");
    const char *profile_env = std::getenv("CHOLESKY_DAG_PROFILE");
    bool profile_enabled = profile_env && std::string_view(profile_env) == "1";
    ws_dag_profile profile;
    auto ready = clock::now();
    ws_dag_status status = ws_dag_run_ordered_with_spawn(graph.get(), policy, mode,
                                                        profile_enabled ? &profile : nullptr);
    auto finished = clock::now();
    ws_finalize();
    check(status);

    double residual = 0;
    for (std::size_t i = 0; i < blocks.size(); ++i) {
        const double r = cpu::cholesky_residual(tiles * blocks[i], tiles, matrices[i]);
        if (!(r >= 0 && r <= 1e-10)) {
            std::cerr << "Validation failed for matrix " << i << ", residual " << r << '\n';
            return 1;
        }
        if (r > residual) residual = r;
    }
    if (batch) {
        std::cout << "Matrices: " << blocks.size() << '\n'
                  << "Tasks: " << tasks.size() << '\n';
    }
    std::cout << std::setprecision(9) << std::fixed
              << "DAG build (s): " << std::chrono::duration<double>(built - started).count() << '\n'
              << "DAG execute (s): " << std::chrono::duration<double>(finished - ready).count() << '\n'
              << std::scientific << "Relative residual: " << residual << '\n';
    if (profile_enabled) {
        std::cout << "DAG profile (ns): " << profile.lock_calls << ',' << profile.lock_wait_ns
                  << ',' << profile.lock_wait_max_ns << ',' << profile.lock_hold_ns << ','
                  << profile.spawn_calls << ',' << profile.spawn_ns << ',' << profile.spawn_max_ns << '\n';
    }
    std::cout << "Validation succeeded.\n";
    return 0;
} catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
}
