# pipeline

The Go SDK an author writes a Graphene pipeline with. One ordinary Go binary
holds the typed params and result, the run workflow, resource declarations and
machine actions. That same binary exposes the `plan`, `push` and `run` commands
and, in server mode, serves the worker queues it needs.

On top of Temporal the SDK adds Graphene's product model:

- non-blocking typed resource handles and an explicit `Ready`;
- the ownership tree, cascading delete, stands and bounded lifetime;
- agents for existing and created machines, selections and action fan-out;
- activity retry guarantees, including at-most-once for irreversible work;
- artifacts, secret/var references, triggers and cross-pipeline links;
- declared network/data flows and attribution of events, logs, metrics and traces.

The user guide and SDK reference are in the
[Graphene docs](https://graphene-ci.github.io/docs/sdk/main).

## Install

Releases: [github.com/graphene-ci/pipeline/releases](https://github.com/graphene-ci/pipeline/releases).

Add the SDK to a pipeline module:

```bash
go get github.com/graphene-ci/pipeline@latest   # or @v0.1.1
```

A minimal pipeline:

```go
package main

import "github.com/graphene-ci/pipeline/pkg/pipeline"

type Params struct {
	Msg string `json:"msg" validate:"required"`
}
type Result struct {
	Echo string `json:"echo"`
}

func run(_ pipeline.Context, p Params) (Result, error) {
	return Result{Echo: "echo: " + p.Msg}, nil
}

func main() { pipeline.Main("echo", run) }
```

The binary then offers `plan` (local, no server), `push` and `run`.

## Packages

| Path | Purpose |
|---|---|
| `pkg/pipeline` | `Main`, `Prepare`, the run context, resources, agents, flows and the built-in CLI |
| `pkg/pipelinetest` | isolated Graphene contract simulator on Temporal testsuite |
| `pkg/activity` | agent actions and execution guarantees |
| `pkg/artifact`, `pkg/file` | artifact and file sources |
| `pkg/trigger` | manual, cron, webhook and upstream triggers |
| `pkg/obs` | attributed telemetry from user code; the executor's local OTLP intake for workload containers |
| `pkg/id`, `pkg/ref`, `pkg/wire` | identifiers, references and wire conventions |
| `pkg/flow/*` | durable system-resource definitions |

## Позиция исходника в трассе

`activity.WithSourcePosition(activity.SourcePosition{File: "bench/main.star", Line: 42, Column: 1})`
помечает существующий `RunActivity`-спан каждого исполнения вызова, включая
ретраи. Ключи: `code.file.path` (строка), `code.line.number` и
`code.column.number` (целые). Опция не добавляет спанов и не помечает `ensure`.
Без опции этих атрибутов нет.

Путь должен быть нормализованным и относительным к корню исходников, с `/` и
длиной до 1024 байт. Строка и столбец считаются с 1. Неверная позиция отклоняет
вызов до отправки. Через заголовок Temporal сохраняется только позиция; она
попадает в историю workflow и телеметрию, поэтому путь не должен содержать секреты.

## Build and check

```bash
make configure
make lint
make test
make build
```

## Локальные тесты пайплайнов

`pkg/pipelinetest` подключается к Temporal `TestWorkflowEnvironment` и проверяет
пайплайн с моделью агентов, ресурсов, артефактов и владения. Пользовательские
activities требуют явных подмен; инфраструктура не запускается. Руководство и
границы модели: [локальные тесты](https://graphene-ci.github.io/docs/sdk/testing).

В `pipelinetest.Install` детектор блокировки по умолчанию даёт шагу workflow
10 секунд реального времени без передачи управления. Виртуальные таймеры
этот бюджет не расходуют. Ненулевой `worker.Options.DeadlockDetectionTimeout`
переопределяет только порог детектора; настройки рабочих воркеров не меняются.

`make test` включает тесты readiness, capability selection, cleanup, TTL,
отмены, retry и at-most-once. Для проверки конкурентного исполнения:

```bash
go test -race ./pkg/pipelinetest/...
```

Перенос трассы в стартованный workflow проверяется на настоящем Temporal —
только по явному включению, бинарник CLI Temporal задаётся переменной:

```bash
GRAPHENE_TEMPORAL_IT=1 TEMPORAL_CLI=/path/to/temporal \
  go test -run TestTraceStartsOnTemporal ./pkg/obs/
```

## Release

A pushed semver tag (`vX.Y.Z`) is the release — the Go module proxy serves it,
and the release workflow creates the matching GitHub Release page:

```bash
make ver v=0.1.1        # or: make bump TYPE=patch
```

Machine commands (`pkg/machine`) execute in the host mount namespace and root
through the host's `/usr/bin/nsenter` (util-linux). Machine agents must preserve
host capabilities and device access. This makes mounts visible to Docker and
other host services. Direct execution without `GRAPHENE_MACHINE_ROOT` uses
ordinary process execution.
