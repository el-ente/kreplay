# kreplay: notes for agents working on this repository

kreplay records Kafka topics into scenario files and replays them with the original timing. One scenario can hold several topics on a single timeline; replay sends each record to the target of its topic (`TopicRouting`). It is a general-purpose, production tool: it must work with any cluster, any security setup and any message format, and it is meant to be used by people and by AI agents.

## Rule: keep the agent skill in step with the program

`skill/kreplay/SKILL.md` (and `skill/kreplay/reference/`) teaches agents how to use kreplay. **Every change to the program's behaviour updates the skill in the same change**: commands, options and their defaults, JSON output fields, exit codes, the scenario file format, error behaviour, installation steps and security setup. Update `README.md` too when it describes the same thing.

`SkillDocumentationTest` fails when a command or option is missing from `SKILL.md`; it does not check descriptions, defaults or JSON fields, so review those by hand. `install.sh` installs the skill; keep it working with any new files under `skill/kreplay/`.

## Build and test

- JDK 21. Use the wrapper: `./gradlew spotlessApply build` formats the code, compiles, and runs unit and integration tests. Integration tests start Kafka with Testcontainers, so they need Docker.
- `./gradlew test` runs only unit tests; `./gradlew integrationTest --tests '<class>'` runs one integration test class.
- `./gradlew installDist` builds `build/install/kreplay/bin/kreplay` for development.
- Release formats: `./gradlew platformDistTar` (archive with a jlink runtime for the build machine's platform; needs a JDK with `jmods`) and `./gradlew shadowJar` (all-in-one JAR). `./gradlew platformDistTest` runs the security integration tests against the unpacked archive; `scripts/smoke-test.sh` checks a launcher without Kafka. When code starts using a JDK module that is not in `runtimeModules` in `build.gradle.kts`, add it there.
- CI (`.github/workflows/ci.yml`) runs the build, the Linux archive tests and the JAR smoke test. `Release` builds Linux and macOS archives (x64 and ARM) and the JAR, and publishes them for a `v*` tag. `Benchmark` and `Long benchmark` measure replay precision on GitHub runners.

## Conventions

- Code, comments, docs and commit messages in English. Formatting is google-java-format via Spotless; the build fails on warnings (`-Werror`).
- Messages are opaque bytes: never deserialize keys, values or headers.
- Never assume a security setup. Kafka settings come only from client properties (`-c`, `KREPLAY_KAFKA_*`, `-X`, `-b`); support new setups through properties or JARs in `ext/`, not special code. Add a case to `SecurityModesIT` when a setup can be tested with Testcontainers.
- Every command supports `--json`: one JSON object on standard output, logs on standard error. Keep exit codes in `ExitCodes` and document them in the README and the skill.
- Nothing on the replay scheduler thread may block, log or allocate more than needed; measure precision changes with `bench/run-benchmarks.sh` before and after.
- Bump `ScenarioFormat.VERSION` for any change to the file format and keep older versions readable. `src/test/resources/scenarios/` holds files written by earlier versions' code; add one for the outgoing version when you bump it, and keep the tests that read them.
