#pragma once

#include <Accelerate/Accelerate.h>

using lapack_int = int;
constexpr int LAPACK_ROW_MAJOR = 101;

/* A row-major lower triangle is the upper triangle of the same buffer
 * interpreted in column-major order. */
inline lapack_int LAPACKE_dpotrf2(int layout, char triangle, lapack_int n,
                                  double *a, lapack_int lda)
{
    if (layout != LAPACK_ROW_MAJOR) return -1;
    const char transposed = triangle == 'L' ? 'U' : 'L';
    lapack_int info = 0;
    dpotrf2_(&transposed, &n, a, &lda, &info);
    return info;
}
