# CHANGELOG

<!-- version list -->

## [1.40.0](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.39.0...v1.40.0) (2026-12-16)


### Features

* **recovery:** verify installed CLI retries and guard Parquet publication ([#175](https://github.com/caiopizzol/cnpj-data-pipeline/issues/175)) ([5179eca](https://github.com/caiopizzol/cnpj-data-pipeline/commit/5179eca3830fc5409d1db86e839d125d4d0a2660))
* **verify:** require PostgreSQL and isolate full pipeline checks ([#173](https://github.com/caiopizzol/cnpj-data-pipeline/issues/173)) ([046bacf](https://github.com/caiopizzol/cnpj-data-pipeline/commit/046bacf1d709654e830572c3411db98b3e5649e0))
* **verify:** select checks from Git changes and guide agents ([#178](https://github.com/caiopizzol/cnpj-data-pipeline/issues/178)) ([d184a92](https://github.com/caiopizzol/cnpj-data-pipeline/commit/d184a9273837aab751ecea0bff5f1e6d79e77248))


### Performance Improvements

* **guards:** bound repeated scans of nested exception paths ([#167](https://github.com/caiopizzol/cnpj-data-pipeline/issues/167)) ([e92bb57](https://github.com/caiopizzol/cnpj-data-pipeline/commit/e92bb57c3cf5d7f94086ea2aa3b4542e99a2a31d))

## [1.39.0](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.10...v1.39.0) (2026-12-16)


### Features

* **cli:** download and run ECF tax regimes separately ([#60](https://github.com/caiopizzol/cnpj-data-pipeline/issues/60)) ([#156](https://github.com/caiopizzol/cnpj-data-pipeline/issues/156)) ([87ffc26](https://github.com/caiopizzol/cnpj-data-pipeline/commit/87ffc26a7385239bfff5c825efdf9e7a26a44381))
* **processor:** support UTF-8 comma-delimited ECF CSVs and normalize CNPJ/SCP ([#60](https://github.com/caiopizzol/cnpj-data-pipeline/issues/60)) ([#152](https://github.com/caiopizzol/cnpj-data-pipeline/issues/152)) ([abe220a](https://github.com/caiopizzol/cnpj-data-pipeline/commit/abe220a727e619b59829d01cbe397b03f19b28ac))
* **recipes,docs:** add ECF join recipe and documentation ([#60](https://github.com/caiopizzol/cnpj-data-pipeline/issues/60)) ([#158](https://github.com/caiopizzol/cnpj-data-pipeline/issues/158)) ([3fd24ec](https://github.com/caiopizzol/cnpj-data-pipeline/commit/3fd24ecbf2aad82264ba29d8bdb84c5ddd3ca347))
* **schema:** add regimes_tributarios table and ECF file mappings ([#60](https://github.com/caiopizzol/cnpj-data-pipeline/issues/60)) ([#151](https://github.com/caiopizzol/cnpj-data-pipeline/issues/151)) ([a3d155d](https://github.com/caiopizzol/cnpj-data-pipeline/commit/a3d155d7ce4372c383af45985c65278a79bc74f3))


### Bug Fixes

* **ci:** update README contributors through pull requests ([#166](https://github.com/caiopizzol/cnpj-data-pipeline/issues/166)) ([dbd63c0](https://github.com/caiopizzol/cnpj-data-pipeline/commit/dbd63c03fc22407868a3fa59ce7f74ea4bc30096))


### Performance Improvements

* **search:** optimize company name lookups ([#142](https://github.com/caiopizzol/cnpj-data-pipeline/issues/142)) ([fb8e90c](https://github.com/caiopizzol/cnpj-data-pipeline/commit/fb8e90cbb2acc6060ddc595f548364851f95ab2b))

## [1.38.10](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.9...v1.38.10) (2026-10-18)


### Bug Fixes

* **database:** truncate replace tables without CASCADE ([#146](https://github.com/caiopizzol/cnpj-data-pipeline/issues/146)) ([54a6592](https://github.com/caiopizzol/cnpj-data-pipeline/commit/54a659287defda40a466160424ca8fe4ba6325ef))
* **downloader:** share one download limiter across every download path ([#149](https://github.com/caiopizzol/cnpj-data-pipeline/issues/149)) ([f8aae2d](https://github.com/caiopizzol/cnpj-data-pipeline/commit/f8aae2d09649e68d3e7a222b64e0f4a424a04fe1))
* **main:** refuse to start while another run holds TEMP_DIR ([#148](https://github.com/caiopizzol/cnpj-data-pipeline/issues/148)) ([6b1ceae](https://github.com/caiopizzol/cnpj-data-pipeline/commit/6b1ceaeea440f63ed20705f7370439ee5c2bb824))
* **packaging:** ship initial.sql in the wheel ([#147](https://github.com/caiopizzol/cnpj-data-pipeline/issues/147)) ([987febc](https://github.com/caiopizzol/cnpj-data-pipeline/commit/987febcdb71693587bf15a6e335bffee3f4e0b4e))
* **processor:** keep scheduled Simples and MEI exclusion dates ([#144](https://github.com/caiopizzol/cnpj-data-pipeline/issues/144)) ([e4ffed8](https://github.com/caiopizzol/cnpj-data-pipeline/commit/e4ffed899cb0e44f72bfcee5961622fcfd9bccdb))
* **recipes:** run each recipe in one transaction ([#145](https://github.com/caiopizzol/cnpj-data-pipeline/issues/145)) ([887c3de](https://github.com/caiopizzol/cnpj-data-pipeline/commit/887c3ded18bcd03e26b10e8024709fc8e380cd0d))


### Documentation

* correct sócio pais padding claim ([#143](https://github.com/caiopizzol/cnpj-data-pipeline/issues/143)) ([85a11af](https://github.com/caiopizzol/cnpj-data-pipeline/commit/85a11afc9997e022aaf732817603c5d3fb0ac2fe))

## [1.38.9](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.8...v1.38.9) (2026-09-08)


### Bug Fixes

* **ci:** isolate published image platform checks ([#138](https://github.com/caiopizzol/cnpj-data-pipeline/issues/138)) ([cd4ea4b](https://github.com/caiopizzol/cnpj-data-pipeline/commit/cd4ea4b75815782df270eabb91caaac81482e9fb))

## [1.38.8](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.7...v1.38.8) (2026-09-08)


### Bug Fixes

* **downloader:** clean only owned download files ([#137](https://github.com/caiopizzol/cnpj-data-pipeline/issues/137)) ([ea8e8f9](https://github.com/caiopizzol/cnpj-data-pipeline/commit/ea8e8f944c9eb4a1d049904c43aa04fd7d76d162))
* **parquet:** retry post-file commands on resume ([#136](https://github.com/caiopizzol/cnpj-data-pipeline/issues/136)) ([ad1d8ff](https://github.com/caiopizzol/cnpj-data-pipeline/commit/ad1d8fff58a001828dc810cb6e6ebf5a58b8f3fd))
* **pipeline:** validate modes and publish manifests atomically ([#135](https://github.com/caiopizzol/cnpj-data-pipeline/issues/135)) ([0aa2149](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0aa214972960b218b795e837c0be1234be5d7ec6))


### Performance Improvements

* **benchmark:** measure PostgreSQL sample loads ([#133](https://github.com/caiopizzol/cnpj-data-pipeline/issues/133)) ([9e62e18](https://github.com/caiopizzol/cnpj-data-pipeline/commit/9e62e18ab19891a738994c923cb2a5d63081918a))

## [1.38.7](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.6...v1.38.7) (2026-09-08)


### Bug Fixes

* **postgres:** handle duplicates in first replace batch ([#129](https://github.com/caiopizzol/cnpj-data-pipeline/issues/129)) ([95cda62](https://github.com/caiopizzol/cnpj-data-pipeline/commit/95cda624189a374f1399781b1b73488c00af01a9))

## [1.38.6](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.5...v1.38.6) (2026-09-08)


### Bug Fixes

* **postgres:** mark ZIP complete after all CSVs load ([#127](https://github.com/caiopizzol/cnpj-data-pipeline/issues/127)) ([0280fcf](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0280fcffd1938d3bffcefd7eb51e496b8b9756d1))

## [1.38.5](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.4...v1.38.5) (2026-09-08)


### Bug Fixes

* **downloader:** discard rejected ZIP caches ([#123](https://github.com/caiopizzol/cnpj-data-pipeline/issues/123)) ([159562b](https://github.com/caiopizzol/cnpj-data-pipeline/commit/159562b80f8530a77ea48ea2fefd78633c7f1aa8))
* **downloader:** isolate monthly caches and reject empty archives ([#120](https://github.com/caiopizzol/cnpj-data-pipeline/issues/120)) ([bb3a515](https://github.com/caiopizzol/cnpj-data-pipeline/commit/bb3a5157edc44cd6b11573a598383444e713ed49))
* **postgres:** preserve completed shards on replace restart ([#126](https://github.com/caiopizzol/cnpj-data-pipeline/issues/126)) ([c4e7dc3](https://github.com/caiopizzol/cnpj-data-pipeline/commit/c4e7dc3633b36e6976ba858e195bc7febb374c10))


### Performance Improvements

* **pipeline:** benchmark loading and enforce coverage ([#125](https://github.com/caiopizzol/cnpj-data-pipeline/issues/125)) ([d20bc8c](https://github.com/caiopizzol/cnpj-data-pipeline/commit/d20bc8c072eea07a5f93612fb65e1e098896b110))

## [1.38.4](https://github.com/caiopizzol/cnpj-data-pipeline/compare/v1.38.3...v1.38.4) (2026-09-07)


### Documentation

* clarify recurring pipeline updates ([#105](https://github.com/caiopizzol/cnpj-data-pipeline/issues/105)) ([da17731](https://github.com/caiopizzol/cnpj-data-pipeline/commit/da177311ec302a33c87a784454052588a6bac19d))
* correct comment guarantees and strengthen audit tests ([#110](https://github.com/caiopizzol/cnpj-data-pipeline/issues/110)) ([c4a1fce](https://github.com/caiopizzol/cnpj-data-pipeline/commit/c4a1fceda50ca48fab3639841686ee10f682aebf))
* document adaptive-concurrency and progress-aware retry config ([#103](https://github.com/caiopizzol/cnpj-data-pipeline/issues/103)) ([da39787](https://github.com/caiopizzol/cnpj-data-pipeline/commit/da397872837efc8ef1ad93d94688415d568c0db5))
* **features:** map CLI and SQL replay routes ([#112](https://github.com/caiopizzol/cnpj-data-pipeline/issues/112)) ([87780c8](https://github.com/caiopizzol/cnpj-data-pipeline/commit/87780c801f5b5f8ab0fdfbc7683d511935c52eff))
* **product:** map pipeline scope and capabilities ([#111](https://github.com/caiopizzol/cnpj-data-pipeline/issues/111)) ([1c20bfe](https://github.com/caiopizzol/cnpj-data-pipeline/commit/1c20bfe536fb030eddd254492a6075838c9f9556))

## v1.38.3 (2026-07-09)

### Bug Fixes

- **downloader**: Gate every attempt on adaptive concurrency, back off no-progress retries
  ([#102](https://github.com/caiopizzol/cnpj-data-pipeline/pull/102),
  [`444bef0`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/444bef08072fa8d3be83edf277b2033d8f1382e0))

- **downloader**: Record adaptive stalls before the stream permit releases
  ([#102](https://github.com/caiopizzol/cnpj-data-pipeline/pull/102),
  [`444bef0`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/444bef08072fa8d3be83edf277b2033d8f1382e0))


## v1.38.2 (2026-07-09)

### Bug Fixes

- **downloader**: Reset the retry budget when a stalled attempt made progress
  ([#101](https://github.com/caiopizzol/cnpj-data-pipeline/pull/101),
  [`565c03e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/565c03e437e68fa6442e94696371891c44aeaade))


## v1.38.1 (2026-07-08)

### Bug Fixes

- **downloader**: Detect read timeouts by exception type, prune stale partials
  ([#99](https://github.com/caiopizzol/cnpj-data-pipeline/pull/99),
  [`9c412c2`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/9c412c2030e94e3622053d56629f4d6c04091a26))

- **downloader**: Prune only downloader-owned resume files in shared temp dirs
  ([#99](https://github.com/caiopizzol/cnpj-data-pipeline/pull/99),
  [`9c412c2`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/9c412c2030e94e3622053d56629f4d6c04091a26))

- **downloader**: Typed read-timeout detection and stale-partial pruning
  ([#99](https://github.com/caiopizzol/cnpj-data-pipeline/pull/99),
  [`9c412c2`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/9c412c2030e94e3622053d56629f4d6c04091a26))


## v1.38.0 (2026-07-08)

### Features

- **downloader**: Degrade concurrency when the server stalls parallel streams
  ([#98](https://github.com/caiopizzol/cnpj-data-pipeline/pull/98),
  [`b4d4c75`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/b4d4c75dd9b59a7ad82b958c3bfcc065afa27734))


## v1.37.0 (2026-07-08)

### Bug Fixes

- **downloader**: Only treat empty keep-alive chunks as stall evidence, document new env knobs
  ([#97](https://github.com/caiopizzol/cnpj-data-pipeline/pull/97),
  [`7c2e32e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/7c2e32eec21e3d097e23fc1128cee1d39c75477c))

### Features

- **downloader**: Stall watchdog and periodic progress logging
  ([#97](https://github.com/caiopizzol/cnpj-data-pipeline/pull/97),
  [`7c2e32e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/7c2e32eec21e3d097e23fc1128cee1d39c75477c))

### Testing

- **downloader**: Cover stall-mapping branches (empty-chunk raise, ConnectionError read-timeout,
  unmapped ConnectionError) ([#97](https://github.com/caiopizzol/cnpj-data-pipeline/pull/97),
  [`7c2e32e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/7c2e32eec21e3d097e23fc1128cee1d39c75477c))


## v1.36.1 (2026-07-08)

### Bug Fixes

- **downloader**: Crc-validate cached zips and keep .part resume state across runs
  ([#96](https://github.com/caiopizzol/cnpj-data-pipeline/pull/96),
  [`2579958`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/257995822e286778df4f76fe4b40ec3b073c89b4))

- **downloader**: Resume large downloads instead of restarting from zero
  ([#96](https://github.com/caiopizzol/cnpj-data-pipeline/pull/96),
  [`2579958`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/257995822e286778df4f76fe4b40ec3b073c89b4))

- **downloader**: Scope partials by month, force identity encoding on ranged downloads
  ([#96](https://github.com/caiopizzol/cnpj-data-pipeline/pull/96),
  [`2579958`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/257995822e286778df4f76fe4b40ec3b073c89b4))

### Testing

- **downloader**: Cover remaining resume branches
  ([#96](https://github.com/caiopizzol/cnpj-data-pipeline/pull/96),
  [`2579958`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/257995822e286778df4f76fe4b40ec3b073c89b4))

- **downloader**: Cover resume error and finalize branches
  ([#96](https://github.com/caiopizzol/cnpj-data-pipeline/pull/96),
  [`2579958`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/257995822e286778df4f76fe4b40ec3b073c89b4))


## v1.36.0 (2026-07-01)

### Documentation

- Note alphanumeric CNPJ support (v1.35.0) in README
  ([#92](https://github.com/caiopizzol/cnpj-data-pipeline/pull/92),
  [`c113470`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/c113470f9693d03d2196f68ad0fcd130132bbef1))

- **cnpj**: Document the lowercase-input policy for alphanumeric CNPJ
  ([#93](https://github.com/caiopizzol/cnpj-data-pipeline/pull/93),
  [`d3ba638`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/d3ba63860e14b7c081ffa19f2a4e77e300305bc4))

### Features

- **recipes**: Add cnaes_hierarquia hierarchy recipe
  ([#95](https://github.com/caiopizzol/cnpj-data-pipeline/pull/95),
  [`b644fca`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/b644fcae123f9aecc083fd99f4424cdf6ac3a431))


## v1.35.0 (2026-06-30)

### Documentation

- **cnpj**: Correct stale 14-digit wording to 14-character
  ([#91](https://github.com/caiopizzol/cnpj-data-pipeline/pull/91),
  [`f7839bd`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/f7839bd8ff636058ac8aa1ed9f09b69b45cd4498))

### Features

- **cnpj**: Support alphanumeric CNPJ (Receita 2026-07)
  ([#91](https://github.com/caiopizzol/cnpj-data-pipeline/pull/91),
  [`f7839bd`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/f7839bd8ff636058ac8aa1ed9f09b69b45cd4498))


## v1.34.0 (2026-06-30)

### Features

- **recipes**: Socios_detalhe with sócio domain labels
  ([`8280fb4`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/8280fb45d2d32766aded2c1d4b774ea667d95f92))


## v1.33.0 (2026-06-30)

### Features

- **recipes**: Add SERPRO domain labels for porte, situacao, matriz/filial
  ([`673c66c`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/673c66c7473b3efc803a5bcb0047ea6bda4b1f5b))


## v1.32.0 (2026-06-29)

### Bug Fixes

- **recipes**: Reflect qualificacao 36 supplement and cover format_report
  ([#87](https://github.com/caiopizzol/cnpj-data-pipeline/pull/87),
  [`2c3eea3`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/2c3eea31f441fb62765c16151bc0e948a41674ec))

### Features

- **recipes**: Enriched-missing quality flags + expanded report
  ([#87](https://github.com/caiopizzol/cnpj-data-pipeline/pull/87),
  [`2c3eea3`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/2c3eea31f441fb62765c16151bc0e948a41674ec))

- **recipes**: Enriched-missing quality flags and expanded report
  ([#87](https://github.com/caiopizzol/cnpj-data-pipeline/pull/87),
  [`2c3eea3`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/2c3eea31f441fb62765c16151bc0e948a41674ec))


## v1.31.0 (2026-06-29)

### Bug Fixes

- **recipes**: Resolve pais 015/042 (SERPRO stores them unpadded)
  ([#86](https://github.com/caiopizzol/cnpj-data-pipeline/pull/86),
  [`253ed3e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/253ed3e68b578f99ddfa8992d43e7a2105858349))

- **recipes**: Resolve qualificacao 36 (legacy) and expand pais supplements
  ([#86](https://github.com/caiopizzol/cnpj-data-pipeline/pull/86),
  [`253ed3e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/253ed3e68b578f99ddfa8992d43e7a2105858349))

### Documentation

- Add agent-facing pickled context ([#85](https://github.com/caiopizzol/cnpj-data-pipeline/pull/85),
  [`14904ae`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/14904aee94cb3ec040973409729bc21306661483))

- Fix stale prose for qualificacao 36 and supplemental sources
  ([#86](https://github.com/caiopizzol/cnpj-data-pipeline/pull/86),
  [`253ed3e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/253ed3e68b578f99ddfa8992d43e7a2105858349))

### Features

- **recipes**: Add reference_domains_enriched, resolve supplemental codes
  ([#86](https://github.com/caiopizzol/cnpj-data-pipeline/pull/86),
  [`253ed3e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/253ed3e68b578f99ddfa8992d43e7a2105858349))

- **recipes**: Enriched reference domains + resolve supplemental codes
  ([#86](https://github.com/caiopizzol/cnpj-data-pipeline/pull/86),
  [`253ed3e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/253ed3e68b578f99ddfa8992d43e7a2105858349))

### Testing

- Add pickled coverage ([#84](https://github.com/caiopizzol/cnpj-data-pipeline/pull/84),
  [`5da70b8`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/5da70b88726cd278d14e0b6491ea574dec5ac8bc))


## v1.30.0 (2026-05-26)

### Documentation

- Move socios upgrade instructions to docs/upgrading.md (#78)
  ([#82](https://github.com/caiopizzol/cnpj-data-pipeline/pull/82),
  [`7b2e4e7`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/7b2e4e75d5dfc58e5a93eac1edab70ef70b8548c))

### Features

- **recipes**: Add uf+razao text_pattern_ops composite index
  ([#83](https://github.com/caiopizzol/cnpj-data-pipeline/pull/83),
  [`bca0a8b`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/bca0a8b15442451d9cb56c7496faa8ceb2e70f9b))


## v1.29.1 (2026-05-26)

### Bug Fixes

- **socios**: Switch PK to deterministic socio_id (#78)
  ([#81](https://github.com/caiopizzol/cnpj-data-pipeline/pull/81),
  [`0f72d67`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0f72d67ddcc8cc6b9cc38649ded8570add3f7200))


## v1.29.0 (2026-05-25)

### Features

- **database**: Pass DATABASE_URL DSN through to psycopg2 (#79)
  ([#80](https://github.com/caiopizzol/cnpj-data-pipeline/pull/80),
  [`f0cc085`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/f0cc08589c0fa45746b24ffd931ffab953bd7653))


## v1.28.0 (2026-05-24)

### Features

- **recipes**: Add empresas_busca_nome_counts.sql (recipeVersion 1)
  ([#77](https://github.com/caiopizzol/cnpj-data-pipeline/pull/77),
  [`6ce72c8`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/6ce72c83a87ddbcccf26f6ca014a6103a75bf6f8))


## v1.27.0 (2026-05-23)

### Chores

- **hooks**: Add ruff format --check parity step to lefthook
  ([`45ff890`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/45ff89098f63a61b3faf5340af1cf02c18d85879))

### Features

- **recipes**: Add empresas_busca_nome.sql (recipeVersion 1)
  ([#76](https://github.com/caiopizzol/cnpj-data-pipeline/pull/76),
  [`21f9ee5`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/21f9ee54bfc925ea5118065748c80ece60bc12fd))


## v1.26.0 (2026-05-12)

### Features

- **recipes**: Add socios_clean.sql (recipeVersion 1)
  ([`f5133f2`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/f5133f2e0f8edc2406016799225e69d03881f0a9))


## v1.25.0 (2026-05-12)

### Documentation

- Align recipes README tone
  ([`aeb9a7f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/aeb9a7f7de06c0a1b828787c4f3f1164e425ed55))

### Features

- **recipes**: Add socios_quality_flags.sql (recipeVersion 1)
  ([`e9aea82`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/e9aea822cf1953ffb0d4b74deafed1b27b956eda))


## v1.24.0 (2026-05-12)

### Features

- **recipes**: Add cnae_secundaria_exploded.sql (recipeVersion 1)
  ([`0706165`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0706165805860a722177f6293ef3876a254f29bc))


## v1.23.0 (2026-05-12)

### Features

- **recipes**: Add estabelecimentos_clean.sql (recipeVersion 1)
  ([`1890f95`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/1890f95fe1d7cc22de0cb332adcfea611ee5b658))


## v1.22.0 (2026-05-12)

### Documentation

- **data-audit**: Cite official sources, downgrade empirical claims
  ([`8284107`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/82841071eb486d8dd420b4a2a2c45853c2899992))

- **data-audit**: Clarify EX wording (pais 'ativa' -> 'preenchida')
  ([`50bfab9`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/50bfab94a02549bb3bd2b96b6c4d909410e03ab4))

### Features

- **recipes**: Add data_quality_flags.sql (recipeVersion 1)
  ([`955d33d`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/955d33dbedc3fa369f51cd282f4e66a5c97f43ca))


## v1.21.0 (2026-05-12)

### Features

- **processor**: Zero-pad 7-digit numeric CEPs to 8
  ([`b727a06`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/b727a06a87a024911dc50ea75781e5c60d4aec04))


## v1.20.0 (2026-05-12)

### Features

- **scripts**: Add SQL-based measurements to data-quality-report
  ([`b1090d3`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/b1090d346d7287b0c84b002f07a9fde91c27a25b))

- **scripts**: Data-quality-report tool with CNPJ check-digit validation
  ([`711d7be`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/711d7be1441213fcdd6b70143211c9f885fe94ac))


## v1.19.2 (2026-05-12)

### Bug Fixes

- **database**: Handle cross-batch PK overlap under LOADING_STRATEGY=replace
  ([`307e08a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/307e08a0a8eb5a1983132f59454e6942a09ad174))

- **processor**: Detect column-count drift before mapping fields
  ([`d732645`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/d7326450d611bbe9e45b0ab7111aa85492e91de2))

### Code Style

- **tests**: Apply ruff format to test_integration.py
  ([`d1b72d1`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/d1b72d1edc4732c9163a503b1b4ef42b850194c2))

### Documentation

- Add one-line project principle to post-processing.md
  ([`49d0cb2`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/49d0cb2a80cdb29207ebeeaffecb14ee73841a72))

- Align documentation tone with brand
  ([`0eade83`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0eade8335533d74aadaacde8f00afdc801c9d5d1))

- Replace internal infra reference in data audit notes
  ([`49850cd`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/49850cd66b0cb90815f4ae0870425dca24164696))


## v1.19.1 (2026-05-12)

### Bug Fixes

- **release**: Set explicit changelog_file path for semantic-release v10
  ([`828c459`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/828c4596bc833751b4a2ed445e73d6016dfc3084))

### Chores

- Move semantic-release changelog config to new key path
  ([`fe1a01d`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/fe1a01d12d9cfd06868deefe7019f972e5239ef7))


## v1.19.0 (2026-05-12)

### Chores

- **recipes**: Tighten empresa_detalhe release prep
  ([`2b43d97`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/2b43d97986bf47f1c0918ed001cd58bf518e9235))

### Code Style

- **tests**: Apply ruff format to test_integration.py
  ([`a15c7a9`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/a15c7a98d6ec429e4b269d7bd84a6b8a718f233d))

### Documentation

- Add data audit for normalization and recipes
  ([`24b1d42`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/24b1d42e8988b708009cf77f76f1754257d0256c))

### Features

- **recipes**: Add empresa_detalhe for postgres
  ([`110dedf`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/110dedf73e4b18b27585c11ea24d90b76241a371))

### Testing

- **recipes**: Integration tests for empresa_detalhe
  ([`14c9e3b`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/14c9e3bd49c7d3dcf5e2eb1e773dffcf693058d5))


## v1.18.0 (2026-05-12)

### Chores

- Tighten parquet release prep
  ([`e9a386f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/e9a386f8fd67032c1d1245f308832abc5221682e))

### Documentation

- Define normalization and recipe policy
  ([`31032c6`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/31032c6973a4e9055e5655589de2b03e067d1364))

### Features

- **parquet**: Opt-in typed output for dates and numerics (PARQUET_TYPED_OUTPUT)
  ([`a12706f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/a12706f1409366594f44c3032cb404546d756765))


## v1.17.0 (2026-05-12)

### Continuous Integration

- **docker**: Allow manual workflow dispatch so v1.16.0 can be published
  ([`ffe4a20`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/ffe4a2075a926d7a3fe1cdd5662a13d250672b4b))

- **docker**: Support manual dispatch with explicit tag; bump actions
  ([`19cc926`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/19cc92655835440af88c2c2d581a3e6466206a71))

### Documentation

- Credit @renerlemes for the Docker image proposal
  ([#73](https://github.com/caiopizzol/cnpj-data-pipeline/pull/73),
  [`bb46026`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/bb46026daac02dce28706880641a0ad62d57920b))

### Features

- **parquet**: Enrich manifest with version metadata
  ([`274e43f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/274e43f14914b2153a3261686e54fed52df6bd6b))


## v1.16.0 (2026-04-22)

### Documentation

- Improve prerequisites section with descriptions and cross-platform install
  ([`8ddcc1a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/8ddcc1a4c22db8d76576aba356b225fb0ed01c44))

### Features

- **docker**: Publish multi-arch image to GHCR on release (#73)
  ([#74](https://github.com/caiopizzol/cnpj-data-pipeline/pull/74),
  [`09a63d4`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/09a63d4fa1a49cab6df561b0c480e912bc35fad3))


## v1.15.4 (2026-04-09)

### Bug Fixes

- Propagate download failures instead of swallowing
  ([`92ed30a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/92ed30a7306b842445d56c7f338302ef32b13907))

### Testing

- Add Config.from_env() test coverage
  ([`23cbc3a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/23cbc3ac4298de3d12d9df6b2cb84853fe8ce952))

- Add parquet resume/skip and parallel failure tests
  ([`5e6f56a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/5e6f56a946e5d810037ad76ff7aed32299b65e7e))


## v1.15.3 (2026-04-09)

### Bug Fixes

- Use config retry values in Database.connect()
  ([`856ad86`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/856ad864afa8e4981d3540149a5aaf54d163a744))


## v1.15.2 (2026-04-09)

### Bug Fixes

- Propagate errors in sequential processing paths
  ([`963b6ca`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/963b6ca7873a5fb27c5fab1f2f192033a0291d39))


## v1.15.1 (2026-04-09)

### Bug Fixes

- Clean up temp file on encoding conversion failure
  ([`3bbf27b`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/3bbf27b8355513563adb67f4b6e7e9e61ae83356))


## v1.15.0 (2026-04-09)

### Features

- Make base_url and share_token configurable via env
  ([`c93ba39`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/c93ba39d96119e854bf8d205836f352fde0d3b9b))


## v1.14.1 (2026-04-09)

### Bug Fixes

- Pin polars and pyarrow major versions
  ([`a67a948`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/a67a948cc9ed02f0a9279dc3eaa119f452554bf1))

### Chores

- Add PROCESS_WORKERS to .env.example
  ([`feb5042`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/feb50428cc9012147313c02277017920245f4578))

### Documentation

- Fix parquet output structure in README
  ([`1ae95cd`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/1ae95cd94707cfe50610d36bd3b54000158692df))


## v1.14.0 (2026-04-09)

### Features

- Parallel file processing within dependency groups
  ([`21e2697`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/21e2697304cf6369352fe7b56ec0ffaf9d710e49))


## v1.13.0 (2026-04-01)

### Features

- Resume support for parquet export
  ([`2243581`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/224358172150079b9d7dee87d590587a85676afb))


## v1.12.0 (2026-04-01)

### Features

- Single sorted parquet file per table
  ([`b1fe222`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/b1fe2224a394bff18e19c7dc950e525ce59444b9))


## v1.11.1 (2026-04-01)

### Bug Fixes

- Use numbered files to prevent overwrite on flush
  ([`11c215e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/11c215e5c97d750087fef031b3061659b49b2d02))


## v1.11.0 (2026-04-01)

### Features

- Log downloads at INFO when tqdm is disabled (Docker/CI)
  ([`54af1f3`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/54af1f372c9328cc518decc23e7c3c324975513a))


## v1.10.0 (2026-04-01)

### Features

- Add logging for parquet mode progress
  ([`bee3a4e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/bee3a4eb2ac91125583bdd07ef357dc431534d91))

- Add per-file flush and POST_FILE_COMMAND hook for parquet mode
  ([`b26fa78`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/b26fa78ce53210d05290ea13492d93f91e8c24bb))

### Testing

- Add POST_FILE_COMMAND coverage
  ([`c674769`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/c674769f422594be5da6478549f0e89b938dc714))


## v1.9.0 (2026-04-01)

### Features

- Add per-file flush and POST_FILE_COMMAND hook for parquet mode
  ([#63](https://github.com/caiopizzol/cnpj-data-pipeline/pull/63),
  [`435f16a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/435f16a54eb48c0f6ee982c19594e741fbe2beff))

- Per-file flush and POST_FILE_COMMAND for parquet mode
  ([#63](https://github.com/caiopizzol/cnpj-data-pipeline/pull/63),
  [`435f16a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/435f16a54eb48c0f6ee982c19594e741fbe2beff))

### Testing

- Add POST_FILE_COMMAND coverage ([#63](https://github.com/caiopizzol/cnpj-data-pipeline/pull/63),
  [`435f16a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/435f16a54eb48c0f6ee982c19594e741fbe2beff))


## v1.8.0 (2026-03-31)

### Bug Fixes

- Use date parsing instead of regex for calendar validation
  ([#61](https://github.com/caiopizzol/cnpj-data-pipeline/pull/61),
  [`356f728`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/356f72898aee7a6f4ada3e881450b76774e34539))

### Features

- Validar formato dos dados por tipo de campo
  ([#61](https://github.com/caiopizzol/cnpj-data-pipeline/pull/61),
  [`356f728`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/356f72898aee7a6f4ada3e881450b76774e34539))

- Validate field formats before loading
  ([#61](https://github.com/caiopizzol/cnpj-data-pipeline/pull/61),
  [`356f728`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/356f72898aee7a6f4ada3e881450b76774e34539))

### Refactoring

- Extract date_cols to shared _DATE_COLS constant
  ([#61](https://github.com/caiopizzol/cnpj-data-pipeline/pull/61),
  [`356f728`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/356f72898aee7a6f4ada3e881450b76774e34539))


## v1.7.0 (2026-03-31)

### Continuous Integration

- Add AI-powered release notes via semantic-release-ai-notes action
  ([`8764d72`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/8764d729df389337151fbb35f1d805b4483e1770))

### Documentation

- Add all three CNPJ dataset resources to README
  ([#58](https://github.com/caiopizzol/cnpj-data-pipeline/pull/58),
  [`6fba647`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/6fba647595f93945593e3906e3bcddf441babfbf))

- Documentar origem legal e oficial dos dados
  ([#58](https://github.com/caiopizzol/cnpj-data-pipeline/pull/58),
  [`6fba647`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/6fba647595f93945593e3906e3bcddf441babfbf))

- Fix links to use official gov.br URLs for Notas Tecnicas and metadados
  ([#58](https://github.com/caiopizzol/cnpj-data-pipeline/pull/58),
  [`6fba647`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/6fba647595f93945593e3906e3bcddf441babfbf))

### Features

- Add Parquet output format ([#62](https://github.com/caiopizzol/cnpj-data-pipeline/pull/62),
  [`5a1b47f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/5a1b47f82c70fec80c16698a756555655e97bbce))

### Testing

- Add parquet output tests for main.py
  ([#62](https://github.com/caiopizzol/cnpj-data-pipeline/pull/62),
  [`5a1b47f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/5a1b47f82c70fec80c16698a756555655e97bbce))

- Add parquet_writer tests ([#62](https://github.com/caiopizzol/cnpj-data-pipeline/pull/62),
  [`5a1b47f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/5a1b47f82c70fec80c16698a756555655e97bbce))


## v1.6.0 (2026-03-31)

### Documentation

- Document loading strategy in README
  ([#57](https://github.com/caiopizzol/cnpj-data-pipeline/pull/57),
  [`8908dfd`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/8908dfd64e020c4cf207fbae593b99d268d4eba7))

### Features

- Add TRUNCATE+INSERT loading strategy as alternative to UPSERT
  ([#57](https://github.com/caiopizzol/cnpj-data-pipeline/pull/57),
  [`8908dfd`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/8908dfd64e020c4cf207fbae593b99d268d4eba7))

- Adicionar estratégia TRUNCATE+INSERT para carga completa
  ([#57](https://github.com/caiopizzol/cnpj-data-pipeline/pull/57),
  [`8908dfd`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/8908dfd64e020c4cf207fbae593b99d268d4eba7))


## v1.5.0 (2026-03-31)

### Continuous Integration

- Run CI on push to main and release only after CI passes
  ([`34d590b`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/34d590b096aaf660da457072c0b4b4809250510a))

### Features

- Validate data quality before loading
  ([`9a0bcb8`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/9a0bcb80d4f178ea1a6bc1788f9dafa4b82d3ba9))


## v1.4.0 (2026-03-31)

### Features

- Use Polars read_csv_batched and add integration tests
  ([`93a8560`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/93a8560cda91fc451325d50215df80bc65069880))

### Testing

- Add tests for database, main, and processor gaps
  ([`c461630`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/c461630ab25be581b8f2ce63bc3fc29d905794dd))


## v1.3.3 (2026-03-31)

### Bug Fixes

- Prevent silent data loss and improve reliability
  ([`44f3b24`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/44f3b240396be795d0e2429d29394b764561898c))

### Chores

- Add issue templates for bug and feature
  ([`0cbb27f`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0cbb27f8e3e637f4d0d27eae068aebd275e753ec))

- Add lefthook pre-commit
  ([`010582e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/010582eca1f72eae9358c86adf72be4f97190ef7))

- Update readme
  ([`fdf4704`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/fdf4704a0a663b9e7b5d9a847f59ddb5ed1dfe13))

### Documentation

- Add contributors section and auto-update workflow
  ([`cd05529`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/cd05529265251276e90467f0795182762dcbd036))

- Italic
  ([`9a6efc4`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/9a6efc4f19d4eed06e216d5967f2229c3de1145d))

- Update nextcloud url
  ([`75327d6`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/75327d6efcdf1971bfbb55050e362bc7d8b97ff7))

- Update readme with centered layout and cnpj.chat link
  ([`f352d73`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/f352d73e404f6438c6c6a4b1f0aa75c3afb9cb1e))


## v1.3.2 (2026-02-09)

### Bug Fixes

- Adjust downloader to new url
  ([`b1cd64a`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/b1cd64a233d7d02109451d4017f361a445182b1f))

### Chores

- Add badges
  ([`60b3c63`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/60b3c63376dd33b8bdc9edbc2437a18f1bda5941))

- Add codecov
  ([`3a050df`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/3a050df5b86c3edc520b05a862b2f7be05a135bf))

- Fix badge repo
  ([`0f91ae7`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0f91ae773381823cf59c48867771fb96cdf158a9))

- Long lived container
  ([`29dfeb8`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/29dfeb816124f429ee491d9bfdfc30de6bd2f5db))

- Pre-commit and ci for lint, format and test
  ([`0bfcb0c`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/0bfcb0c003fc5a92988f1e317fb7693220bf364c))

### Documentation

- Fix tables relationship
  ([`4e4c062`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/4e4c062d873a8f9e2f2560151e5bf4306d747e63))

- Update readme + new data-schema docs
  ([`02f4cd8`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/02f4cd8c0748ac7249d342648b35ffb241a3d011))

### Testing

- Add tests for processor and downloader modules
  ([`6ad6d65`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/6ad6d650427da578b6a08a55629ce149e817162b))


## v1.3.1 (2026-01-07)

### Bug Fixes

- Resolve Simples.zip processing issue
  ([`27d8fb3`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/27d8fb3ea2256670e5d8b2e86964fbb454adfbf8))

### Refactoring

- Clean up test fixtures and remove redundant tests
  ([`fa8a236`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/fa8a236f36f2afa3491d86520d69628128981ca6))

### Testing

- Add regression tests for Simples.zip processing
  ([`dca665e`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/dca665e0e9b7aa15a4ea75f99e38b7bd2534d00e))


## v1.3.0 (2025-12-15)

### Features

- Polars read from csv utf-8
  ([`4376bdc`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/4376bdc2817530513d1fc35f7f6813816b824b78))


## v1.2.0 (2025-12-15)

### Features

- Process older months
  ([`6dd3f6d`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/6dd3f6d19a6e74f72bf771d91272bc7ec8caee90))


## v1.1.0 (2025-12-15)

### Bug Fixes

- Changelog release
  ([`cf68825`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/cf68825c2b1da03a8f2880d48ba758d1cbd23543))

- Remove changelog
  ([`9f65c59`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/9f65c59bc929b089672f1a2b29cc08a5c5ec3411))

### Features

- Keep downloaded files + skip on localdev
  ([`a551a0b`](https://github.com/caiopizzol/cnpj-data-pipeline/commit/a551a0b821db997a4d56aebcc167145b7e6e7cb6))


## v1.0.0 (2025-12-15)

- Initial Release
