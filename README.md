# HubSkimmer

HubSkimmer pulls events out of an Azure Event Hub into a JSON Lines file, for a time window you choose.

It is a read-only debugging tool. It never writes to the hub, and it doesn't checkpoint or delete anything.
Instead of reading a partition from the start, it **binary-searches each partition by time** to jump
straight to the date you ask for, then reads forward from there and keeps only the events you want.
That makes it practical to pull a one-hour slice out of a hub holding days of data.

It runs on Windows and Linux (.NET 10).

## Contents

- [Quick start](#quick-start)
- [Build](#build)
- [Configure](#configure)
- [Run](#run)
- [How a run works](#how-a-run-works)
- [Output format](#output-format)
- [Filtering events](#filtering-events)
- [Tuning that stays in code](#tuning-that-stays-in-code)
- [GitHub Actions and releases](#github-actions-and-releases)

## Quick start

```
dotnet build -c Release
copy settings.conf.example settings.conf     # Linux/macOS: cp settings.conf.example settings.conf
# edit settings.conf: connection string, hub name, consumer group, and a [jump] window
dotnet run -c Release -- --plan              # shows what would run, without connecting
dotnet run -c Release                        # reads the hub and writes events.jsonl
```

## Build

You need the [.NET 10 SDK](https://dotnet.microsoft.com/download).

```
dotnet build -c Release
```

The result is in `bin/Release/net10.0/`.

### Publish for one platform

```
dotnet publish HubSkimmer.csproj -c Release -r win-x64   --self-contained false -o publish/win-x64
dotnet publish HubSkimmer.csproj -c Release -r linux-x64 --self-contained false -o publish/linux-x64
```

- Publish the `.csproj`, not `HubSkimmer.sln`. A solution can't be built for a single runtime identifier.
- `--self-contained false` makes a small build that needs the **.NET 10 runtime** on the machine that runs it.
  Use `--self-contained true` to bundle the runtime instead. The output is larger and needs no .NET install.
- You can build for either platform from either platform. `linux-arm64` and `win-arm64` work the same way.
- Run the published build with `./HubSkimmer` (Linux), `HubSkimmer.exe` (Windows), or `dotnet HubSkimmer.dll` (both).

The project copies `settings.conf` next to the build output when the file exists. Rebuild after you
edit it, or pass `--settings <path>` to point at the file directly.

## Configure

Copy `settings.conf.example` to `settings.conf` and edit it. `settings.conf` holds a real connection key,
so it is in `.gitignore`. Don't commit it.

The settings file is found in this order:

1. `--settings <path>`, which must exist
2. `settings.conf` in the current directory
3. `settings.conf` next to the executable

The file is `Key=Value` lines. Keys are not case sensitive. `#` and `;` start a comment line. Quotes around a
value are removed.

### Connection and output

| Key | Meaning |
| --- | --- |
| `EVENT_HUB_CONNECTION_STRING` | Required. Also accepted as `ConnectionString` or `Connection`. |
| `EVENT_HUB_NAME` | Hub name. Optional when the connection string has `EntityPath`. Also `EventHubName`, `EventHub`, `Hub`. |
| `EVENT_HUB_CONSUMER_GROUP_NAME` | Consumer group to read with. Default `$Default`. Also `ConsumerGroup`, `Group`. |
| `Output` | Output file, or `-` for stdout. Default `events.jsonl`. The file is replaced on each run. |
| `Partitions` | Comma-separated partition ids. Empty reads every partition. |
| `ReadWaitSeconds` | Seconds of silence that end a partition read once it has caught up. 1 to 300, default 5. |
| `MaxConcurrentPartitions` | Partitions of one window read at the same time. Empty uses the built-in default (5, in `Jumps.cs`). A window can set its own. Lower it if the service is slow or throttles. |

Use a consumer group that nothing else depends on. A debugging group of your own is a good choice.

### Filter and run caps

| Key | Meaning |
| --- | --- |
| `BodyContainsAny` | Keep an event only when its raw body contains one of these values. See [Filtering events](#filtering-events). |
| `StopAfterExported` | Stop the whole run after this many written lines. Empty means no cap. |
| `MaxTimeAfterSeek` | Default seek span for every window. `60m`, `1h30m`, `90s` or `01:00:00`. Empty means no cap. |

### Jumps (date windows)

A window is one `[jump NAME]` section. Put every global key above the first section.
Once a section starts, each key below it belongs to that window.

```
[jump search-missing-events]
From=2026-12-03T13:00:00Z
MaxTimeAfterSeek=60m
MaxKept=1100
```

| Key | Meaning |
| --- | --- |
| `From` | Required. ISO 8601 date, inclusive. The search lands on the first event at or after it. |
| `Until` | Optional absolute end, exclusive. When it and the seek span are both set, the earlier one wins. |
| `MaxTimeAfterSeek` | Optional. Replaces the global value for this window. |
| `MaxConcurrentPartitions` | Optional. Replaces the global value for this window. |
| `MaxKept` | Optional. Stop the window after this many events pass the filters, across all its partitions. |
| `StopAfterExported` | Optional. Stop the window after this many written lines. |
| `Partitions` | Optional. Partition ids for this window. Empty uses the global `Partitions`. |

A date without an offset is read as UTC. A bare number like `MaxTimeAfterSeek=60` is rejected, because its unit
would be a guess.

## Run

```
HubSkimmer [options]
```

| Option | Meaning |
| --- | --- |
| `--settings <path>` | Settings file. Default `settings.conf`. |
| `--connection <string>` | Overrides `EVENT_HUB_CONNECTION_STRING`. |
| `--hub <name>` | Overrides `EVENT_HUB_NAME`. |
| `--consumer-group <name>` | Overrides `EVENT_HUB_CONSUMER_GROUP_NAME`. |
| `--output <path>` | Overrides `Output`. `-` writes to stdout. |
| `--partitions <ids>` | Overrides `Partitions`. |
| `--read-wait-seconds <n>` | Overrides `ReadWaitSeconds`. |
| `--plan` | Prints the windows and filters, then exits without connecting. |
| `--help` | Shows the usage text. |

Command line values override `settings.conf`. Date windows can only be defined in `settings.conf`.

Examples:

```
HubSkimmer --plan                              # check the settings first
HubSkimmer                                     # run every window in settings.conf
HubSkimmer --partitions 21,22 --output out.jsonl
HubSkimmer --output - > events.jsonl           # logs go to stderr, so stdout holds only events
```

Progress and logs go to stderr. Press Ctrl+C to stop. Events already merged stay in the output, which may then be partial.

Exit codes: `0` finished, `1` a settings problem, `2` an unexpected error, `130` stopped with Ctrl+C.

## How a run works

1. **Windows** run one after another, in the order they appear in `settings.conf`.
2. For each window, every partition is **binary-searched** by sequence number, comparing the broker's enqueued
   time, to the first event at or after `From`. A search step is one short read, and a partition usually needs
   a few dozen steps.
3. From that landed event the partition is read forward. It stops at the landed time plus `MaxTimeAfterSeek`,
   at `Until`, when a cap is reached, or when it has caught up with the newest retained event and the hub
   stays quiet for `ReadWaitSeconds`. With no end set it reads through the newest event.
4. The partitions of one window are read **in parallel**, 5 at a time by default. Change that with
   `MaxConcurrentPartitions`.
5. Each partition writes its own file, `<NAME>.p<id>.jsonl`, into a subfolder next to the output
   (`events.jsonl` becomes `events.parts/`). When the window ends, those files are joined in partition order
   into the output and deleted. The subfolder is deleted when the run ends. If a merge fails, its files stay
   there. A run that was killed can leave files behind, and the next run clears them.
6. The first window that writes replaces the output file. Later windows append to it.
7. `MaxKept` and `StopAfterExported` on a window apply to that window. The global `StopAfterExported` counts
   across the whole run, and once it is reached the remaining windows are skipped.

Things to know:

- Only events the hub still retains can be read.
- Windows don't know about each other. Overlapping windows can write the same event twice. Nothing removes
  duplicates.
- The output is grouped by window and partition. It is not sorted by time across partitions.
- Dropped events (those that fail the filters) don't count toward any cap.

## Output format

One JSON object per line. Fields that are empty are left out.

| Field | Meaning |
| --- | --- |
| `jump` | Name of the window that read the event. |
| `partitionId` | Partition the event came from. |
| `sequenceNumber`, `offset` | Position of the event in that partition. |
| `enqueuedTime` | Broker enqueued time. |
| `partitionKey`, `contentType`, `messageId`, `correlationId` | Standard event fields, when set. |
| `properties`, `systemProperties` | Application and system properties, with every value as a string. |
| `bodyEncoding` | `utf8` when the body is text, otherwise `base64`. |
| `bodyCompression` | `gzip` when the body arrived gzip-compressed and was unpacked. Left out otherwise. |
| `body` | The body, as text or base64. For a gzip event this is the unpacked body, not the compressed bytes. |

## Filtering events

**Body text.** `BodyContainsAny` in `settings.conf` keeps an event only when its raw body contains one of the
values. It is a plain substring search over the whole body, not a field match. Each value matches as written, in
upper case and in lower case. Mixed case is not tried. Commas separate values, and the key can repeat. The
search runs on the body bytes before the event is decoded, so dropped events cost very little. Empty keeps
every event.

**Gzip bodies.** Some producers send the body gzip-compressed (content type `application/json; gzip`). Compressed
bytes can't contain readable text, so HubSkimmer unpacks a gzip body first and searches the result. Gzip is
recognised by its header bytes, not by the content type. The output line then holds the readable text, with
`"bodyCompression":"gzip"`, and `Filters.Keep` sees the unpacked `Body` and `BodyBytes` as well. A body that
fails to unpack, or expands past 64 MiB, is left as it arrived.

```
BodyContainsAny=a1ed7b76-ef92-408c-b4b3-5310f602d127
```

**Custom rules.** When a text search isn't enough, edit `Filters.Keep` in `Filters.cs`. It runs only on events that
passed the body search, and it sees the whole event: partition, sequence number, offset, enqueued time,
properties, body and so on.

**The clock.** The search compares the broker enqueued time, which always increases with the sequence number
inside a partition. `DateSeeker.Clock` in `DateSeeker.cs` is where to change that. Any other value must also be
ordered by sequence number inside each partition, or the search lands in the wrong place.

## Tuning that stays in code

These are in `Jumps.cs`:

| Field | Meaning |
| --- | --- |
| `MaxConcurrentPartitions` | The built-in default (5) for the setting of the same name in `settings.conf`, which takes priority. |
| `LogSearchSteps` | Log every binary-search step. Default true. |
| `ReadCacheEvents`, `ReadPrefetchEvents` | SDK read buffering. Unset on purpose, see the notes in the file. |

## GitHub Actions and releases

`.github/workflows/build.yml` runs when you publish a GitHub release. Pushes, branches and pull requests don't trigger it.

- It builds and publishes `win-x64` on a Windows runner and `linux-x64` on a Linux runner, using .NET 10.
- Each build runs `--plan` against `settings.conf.example` as a smoke test.
- Each build packs `HubSkimmer-win-x64.zip` or `HubSkimmer-linux-x64.tar.gz`. Each holds the published build,
  `settings.conf.example` and this README.
- A final job attaches both archives to the release you published. It doesn't create the release or the tag.

To release, create a GitHub release with a new tag (for example `v1.0.0`). The workflow then runs and adds the
archives to it.

The archives are framework-dependent, so they need the .NET 10 runtime. To ship the runtime inside them, change
`--self-contained false` to `true` in the workflow's build and publish steps.
