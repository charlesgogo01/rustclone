# Third-party notices

The SUM parser and checksum/report semantics follow Rclone `fs/operations/check.go` under the MIT notice below. SUM line-fragment and CRLF behavior follows Go `bufio.Reader.ReadLine`; Copyright 2009 The Go Authors, BSD 3-Clause license retained in `licenses/go-LICENSE`. The parser is implemented in Rust and does not invoke Go for native endpoints.

The native INI loader and optional bridge password representation follow Rclone fs/config/obscure and fs/config/crypt.go, including the fixed obscure-format key and the encrypted configuration format. The native glob translator, directory-rule inference, age parsing semantics and path hash partitioning follow Rclone fs/filter/glob.go, filter.go and fs/parseduration.go. The upstream MIT notice is reproduced below. Other Rust dependencies retain their respective licenses.

Copyright (C) 2012 by Nick Craig-Wood http://www.craig-wood.com/nick/

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.



Apache OpenDAL and the object_store_opendal integration are used under Apache-2.0. Their distributed LICENSE and NOTICE are included in licenses/OpenDAL-LICENSE and licenses/OpenDAL-NOTICE.

The FTP adapter uses suppaftp 10.0.2, licensed under MIT OR Apache-2.0, with Rustls for TLS. The Apache-2.0 license text is included in licenses/OpenDAL-LICENSE. Dependency versions and source checksums are recorded in Cargo.lock.

The SFTP adapter uses russh 0.65.2 and russh-sftp 3.0.1 under Apache-2.0. Russh source files retain the notice Copyright 2016 Pierre-Étienne Meunier. The Apache-2.0 license is included in licenses/OpenDAL-LICENSE; the russh-sftp distributed license is included in licenses/russh-sftp-LICENSE. SSH algorithms are provided by these dependencies; no system SSH client or Go executable is used by the native adapter.

The native Azure Blob adapter enables the Azure feature of object_store 0.14.2 (MIT OR Apache-2.0). Its account/emulator constants and credential semantics are also checked against Rclone backend/azureblob/auth/auth.go. The Azurite account key in the development adapter is Microsoft's publicly documented emulator key; it is not a cloud account credential. Azurite and the Python Azure SDK are test fixtures and are not included as runtime dependencies in the Rust binary.

Persistent native TOS multipart requests use reqsign-core 3.3.3 and reqsign-volcengine-tos 3.1.4 (Apache-2.0), the same signing implementation used by OpenDAL. The Apache-2.0 text is retained in licenses/OpenDAL-LICENSE.

The native GCS adapter uses Apache OpenDAL GCS 0.59.5 and reqsign-google 3.3.0 (Apache-2.0). Its explicit INI authentication precedence is checked against Rclone backend/googlecloudstorage/googlecloudstorage.go. fake-gcs-server 1.56.1 and the Python Google Cloud SDK are independent test fixtures, not runtime dependencies. Their executables and private test credentials are not included in this delivery.

The native crypt wrapper follows the pinned Rclone backend/crypt/cipher.go wire format and option semantics, under the Rclone MIT notice above. AES EME is provided by eme-mode 0.3.1, scrypt by scrypt 0.11.0 and authenticated blocks by crypto_secretbox 0.1.1 (MIT OR Apache-2.0). The SafeEncoding alphabet is derived from github.com/Max-Sum/base32768 v0.0.0-20230304063302-18e6ce5945fd, pinned by Rclone v1.76.0; its MIT copyright notice is retained in licenses/base32768-LICENSE. The encoding implementation is native Rust; no Go runtime is used.

## Go time.Duration parsing

The Rust modification-window parser follows the signed nanosecond limits and fractional-mantissa rounding of Go's `src/time/format.go` (`ParseDuration` and `leadingFraction`). This matches Rclone's CLI duration semantics; Go is not a runtime dependency. Copyright 2010 The Go Authors. All rights reserved; BSD 3-Clause license retained in `licenses/go-LICENSE`. Reference: https://go.dev/LICENSE and the locally installed Go 1.20.1 standard-library source.

## Swift modification-time encoding

The S3/TOS decimal modification-time codec follows the integer-nanosecond format of github.com/ncw/swift/v2 v2.0.5 meta.go (floatStringToNs and nsToFloatString), as used by pinned Rclone. Its distributed MIT license is retained in licenses/swift-LICENSE. The implementation is native Rust and has no Swift or Go runtime dependency.

## Additional native hashes

The Dropbox, HiDrive, Mailru and QuickXor algorithms follow the pinned Rclone implementations in backend/dropbox/dbhash, backend/hidrive/hidrivehash, backend/mailru/mrhash and backend/onedrive/quickxorhash. Rclone's MIT notice is retained above. The QuickXor reference also includes the BSD Zero Clause notice of namazso (2022), retained in licenses/quickxor-reference-LICENSE. These are native streaming Rust implementations, not calls to the Go executable.

Whirlpool uses whirlpool 0.10.4 (MIT OR Apache-2.0), BLAKE3 uses blake3 1.8.7 (CC0-1.0 OR Apache-2.0 OR Apache-2.0 WITH LLVM-exception), CRC uses crc32fast 1.5.5 and crc32c 0.6.9 (MIT OR Apache-2.0), and XXH3/XXH128 uses xxhash-rust 0.8.21 (BSL-1.0). Exact dependency checksums are recorded in Cargo.lock; the xxhash-rust Boost license is retained in licenses/xxhash-rust-LICENSE.

## Bucket inventory inputs

CSV parsing uses csv 1.4.0 (MIT OR Unlicense); gzip decoding uses flate2 1.1.10 (MIT OR Apache-2.0), including its Rust decompression dependencies. The MIT license texts are retained in licenses/csv-LICENSE and licenses/flate2-LICENSE; dependency sources and checksums are recorded in Cargo.lock. Inventory schemas follow the public S3, OSS, COS, BOS, OBS and TOS documentation linked in README.md; the parsers are implemented in Rust. OBS signing reuses object_store's AWS V4 signer with unsigned payloads; OBS listing uses a native V1 adapter.
