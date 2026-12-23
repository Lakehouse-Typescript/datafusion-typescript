# Licenses of third-party software

Parts of `datafusion-typescript` are ported from the projects below. Apache DataFusion, Apache Arrow Rust and sqlparser-rs
are under the Apache License 2.0, the license of this package (see `LICENSE`).

## rand, url, chrono

`src/util/rand.ts` is ported from the Rust crate `rand`, `src/util/url.ts` from `url`, and the date formats in
`src/util/time.ts` follow `chrono`. All three can be used under the Apache License 2.0 or the MIT license. Here they are used under the
Apache License 2.0.

## foldhash

The hash function behind `approx_distinct` and similar functions is ported from the Rust crate `foldhash`.

> Copyright (c) 2024 Orson Peters
>
> This software is provided 'as-is', without any express or implied warranty. In no event will the authors be held liable
> for any damages arising from the use of this software.
>
> Permission is granted to anyone to use this software for any purpose, including commercial applications, and to alter it
> and redistribute it freely, subject to the following restrictions:
>
> 1. The origin of this software must not be misrepresented; you must not claim that you wrote the original software. If you
>    use this software in a product, an acknowledgment in the product documentation would be appreciated but is not required.
> 2. Altered source versions must be plainly marked as such, and must not be misrepresented as being the original software.
> 3. This notice may not be removed or altered from any source distribution.

## Arm Optimized Routines

`src/util/libm.ts` and `src/util/libm32.ts` follow the Arm Optimized Routines in `exp`, `log`, `log2` and `pow`, `src/util/libm32.ts` also in
`sin` and `cos`.

> MIT License
>
> Copyright (c) 1999-2019, Arm Limited.
>
> Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation
> files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy,
> modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the
> Software is furnished to do so, subject to the following conditions:
>
> The above copyright notice and this permission notice shall be included in all copies or substantial portions of the
> Software.
>
> THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE
> WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
> COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE,
> ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

## fdlibm

`expm1`, `log1p`, `log10` and the hyperbolic functions in `src/util/libm.ts` and `src/util/libm32.ts` follow fdlibm, and so do `tan`, `acos`,
`atan` and `atan2` in `src/util/libm32.ts`.

> Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
>
> Developed at SunPro, a Sun Microsystems, Inc. business. Permission to use, copy, modify, and distribute this software is
> freely granted, provided that this notice is preserved.

## Test data

The files `test/fixtures/parquet/decimal_old_stats.parquet` and `test/fixtures/parquet/encrypted/*.parquet` are from
[apache/parquet-testing](https://github.com/apache/parquet-testing) (Apache License 2.0). They are not part of the npm package.
