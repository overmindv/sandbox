# Test Source Provider

`TestSourceProvider` resolves test material before the language adapter builds an
execution command. The worker keeps Kafka transport and executor details outside
this layer.

## Interface

`TestSourceProvider.Resolve(ctx, req)` returns a new `RunRequest` with executable
test files or a typed `SourceError`.

Provider errors use stable `Reason` values:

- `unsupported_test_source`
- `object_storage_tests_disabled`
- `invalid_test_suite_ref`
- `test_suite_fetch_failed`
- `test_suite_too_large`
- `test_suite_checksum_mismatch`
- `test_suite_decode_failed`
- `invalid_test_suite`
- `test_suite_id_mismatch`
- `test_suite_version_mismatch`
- `test_suite_mode_mismatch`

Retryable errors are infrastructure failures, such as object storage fetch
errors. Invalid references, malformed suites, size violations, and checksum
mismatches are terminal `invalid_request` results.

## Providers

`InlineProvider` passes through requests with `tests.source=inline`. It is kept
for local development, public tests, and backward-compatible MVP flows.

`ObjectStorageProvider` loads hidden tests by reference:

`<key_prefix>/test-suites/<suite_id>/<version-or-latest>.json`

Kafka requests for `tests.source=object_storage` must contain:

- `suite_id`
- `checksum_sha256`
- optional `version`

The resolved request is converted to `tests.source=inline` internally after the
suite is fetched, decoded, and validated. Object storage reference fields are
cleared before the request reaches the language adapter.

## Suite Manifest

The suite manifest uses `schema_version=sandbox.testsuite.v1`:

- `suite_id`
- optional `version`
- `mode`
- optional `entrypoint`
- `files`
- optional `metadata`

Each file is a normal `SourceFile` with a relative path, base64 content, and an
optional per-file `checksum_sha256`. After resolution, the common security guard
validates the resulting files again.

## Integrity

The Kafka request checksum covers the raw suite manifest bytes in object storage.
This prevents stale, swapped, or corrupted suite manifests from being trusted.

Per-file checksums cover decoded file bytes inside the manifest. A mismatch makes
the suite invalid and does not retry.

## Size Limits

`tests.object_storage.max_bytes` is enforced twice:

- against the raw JSON manifest payload fetched from object storage;
- against the total decoded size of all test files in the manifest.

This keeps both Kafka and worker memory pressure predictable.

## Cache Policy

`tests.object_storage.cache_ttl_ms` controls the in-process suite cache.

- `<= 0`: cache disabled.
- `> 0`: cache enabled for the configured TTL.

Кеш ограничен `cache_max_entries` и `cache_max_bytes`: по умолчанию 128 наборов и
32 MiB. Нулевые значения этих двух параметров выбирают defaults, а не безлимитный
кеш. Верхние пределы: 4096 наборов и 512 MiB. Кеш отключается через TTL, как прежде.

При заполнении вытесняются самые старые добавленные наборы (FIFO). Чтение не
продлевает TTL. Один таймер удаляет истекшие записи даже без запросов; при пустом
кеше таймера нет. Запись тяжелее лимита не кешируется, но выполняется штатно.
Учет байтов включает base64-файлы, пути, checksum и запас на структуры, а не только
JSON manifest. Это не предел RSS: декодирование, активные задания и накладные
расходы Go требуют отдельного запаса памяти. Metadata в кеше не сохраняется.

Ключ кеша остается привязан к пути набора и версии. Checksum проверяется при
каждом обращении. Метрики `sandbox_test_suite_cache_items`,
`sandbox_test_suite_cache_bytes`, `sandbox_test_suite_cache_evictions_total`
не содержат labels с ID, путями или содержимым тестов.

После проверки checksum загруженный или кешированный набор проходит одну и ту же
проверку `suite_id`, версии и `tests.mode`. Несовпадающий непустой режим возвращает
неретраебельную ошибку `test_suite_mode_mismatch`; пустой режим наследуется из
набора. Отклоненный запрос не заполняет кеш. Это относится к `pytest` / `go-test`,
а не к режимам `graded` / `samples` и ссылкам `execution.suite`.

## Закрытые graded inputs (OVM-227)

Graded использует только `execution.suite` и `sandbox.inputs.v1`: UUID suite,
непустая версия (не latest), обязательный SHA-256 raw manifest. Key вычисляется
как `<prefix>/<suite_uuid>/<version>/suite.json`; bucket берётся из config.
Legacy `tests.source=object_storage` не используется для оценивания и сохраняет
прежний формат ссылок.

Reader имеет только Get-интерфейс. S3 дополнительно блокирует Put, чужой bucket,
выход из prefix, traversal и HTTP redirects. Ответ читается с hard limit 8 MiB
(или меньшим config); compressed HTTP response отвергается. ZIP/TAR/GZIP не
распаковываются и не являются допустимыми manifests. JSON строгий.
Graded: до 20 inputs, 64 KiB каждый, 1 MiB суммарно. Legacy: до 32 файлов,
1 MiB/file, 8 MiB суммарно, без повторных и неканонических путей.

`SANDBOX_TESTS_ACCESS_KEY_ID` и
`SANDBOX_ARTIFACTS_ACCESS_KEY_ID` принадлежат разным principals; одинаковые keys
при включённых S3 providers отклоняются config validation. Read-only principal
получает только GetObject в suite prefix, writer — только PutObject в artifact
prefix. Примеры IAM: `deployments/objectstore/suite-reader.policy.json` и
`artifact-writer.policy.json`; перед применением заменить bucket/prefix.
Создание облачных principals и применение IAM выполняет оператор; credentials
не передаются executor и не хранятся в manifests.
