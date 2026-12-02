# cm-sync

Keeps [claude-mem](https://github.com/thedotmack/claude-mem) memory the same on every computer, through a private git repo.

Each device publishes only the rows it created (as JSON Lines) and its work-view ledger, append-only, in `<memory repo>/claude-mem/devices/<device-id>/`, and imports the other devices' rows through its own claude-mem worker (`POST /api/import`), so search and vector indexes stay correct. The one exception is work state (see below); nothing else writes to `claude-mem.db` directly. Published files only ever grow: a changed row or ledger entity is added as a new line, and the last line per key wins on read. Python 3.9+ standard library only; macOS, Linux and Windows.

## Install

```bash
git clone https://github.com/snuffish/cm-sync ~/cm-sync
ln -sf ~/cm-sync/cm-sync ~/.local/bin/cm-sync   # or any directory on PATH
```

On Windows, clone the same way and add the clone's folder to your user `PATH`; `cm-sync.cmd` runs it from cmd and PowerShell (through `py -3`, or `python` when the launcher is missing). Git Bash can use the `cm-sync` script as on macOS and Linux.

The memory repo defaults to `~/.claude-memory`. If it doesn't exist yet, `cm-sync setup` asks for its git URL and clones it there. Override the path with `CM_SYNC_REPO` / `--repo`, and preset the URL with `CM_SYNC_REMOTE` (needed for `setup --yes` or non-interactive runs).

On a new machine:

```bash
cm-sync setup   # checks bun/node/git, the plugin and worker, clones the memory repo, turns on redaction, loads My Rules, names the device
cm-sync         # same as `cm-sync sync`
```

## Commands

| Command                                 | Does                                                                                                                                            |
| --------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `cm-sync` / `cm-sync sync`              | Commit changed notes → pull → import → export → commit this device's folder → push (sync is the default command)                               |
| `cm-sync import`                        | Pull the memory repo, then import other devices' rows and apply their deletions (`--no-pull` to skip the pull, `--full` after a database reset) |
| `cm-sync export`                        | Write this device's rows and work-view ledger to `claude-mem/devices/<device-id>/` (`--with-prompts` to include raw prompts)                    |
| `cm-sync status`                        | Worker, redaction, active My Rules, work-view status (pending rule decisions, progress groups), counts per device, last push                    |
| `cm-sync url`                           | Print the worker URL (`CLAUDE_MEM_WORKER_HOST`/`PORT` from env, then settings, then `127.0.0.1:37700 + uid % 100`, `37777` on Windows)          |
| `cm-sync hooks`                         | Print Claude Code hooks that import on session start and sync on session end                                                                    |
| `cm-sync refile <session-id> <project>` | Move a session's observations and summaries to another project (claude-mem files a session under the folder it started in)                      |

## How it works

- Work state (the lists behind claude-mem's "My Work" page) syncs too. No worker route keeps its timestamps, and claude-mem decides each task's current status by the latest timestamp, so cm-sync inserts other devices' entries into `work_state_entries` directly, the way claude-mem's own cloud sync does: original `created_at_epoch`, plus `origin_device_id`/`origin_local_id` so re-imports are no-ops and imported entries are never published again. It needs claude-mem v15+, and is skipped with a warning on older versions. The tool calls that link a list to the request it came from don't sync, so on other devices the lists can show under "work records need a linked human request" rather than as cards. Pick "All projects" and a wide enough time range to see older entries.
- My Rules sync with work state: rules you set, approve, edit, turn off or dismiss are work-state entries (list `my-rules`). claude-mem rebuilds `~/.claude-mem/MY-RULES.md` only for rules its own cloud sync applies, so after every import cm-sync asks the worker to rebuild it (`POST /api/work-view/rules/load-in-claude-code`, claude-mem 15.1+). It does that only once `~/.claude/CLAUDE.md` loads the file; `cm-sync setup` offers to add that line, so run it once on each device.
- Work-view ledger and rule suggestions sync too: `~/.claude-mem/work-view/` (`story.json`, `request-groups.json`, `progress/`, `alignment.json`) is published as `work-view.jsonl` under each device's folder: one line per changed entity (a progress group, a request group, a conversation, a rule suggestion, the alignment, the story text), and a line with null data when an entity goes away. On import, unreviewed rule suggestions ("Needs your decision") are shared across devices, and any rule resolved on any device (`on`, `off`, `dismissed`, `replaced` in `work_state_entries`) is automatically pruned from `story.json`. Request groups and conversations are additively unioned, progress entries pick the newest check-in, and alignment picks the latest.
- Deleting a row on the device that created it publishes a tombstone, and the other devices delete their copy on the next import.
- Export refuses to run while claude-mem redaction is off and skips `sensitive` observations. When a row looks like a secret it asks whether to delete it, otherwise it aborts (`--exclude-flagged` keeps those rows local instead).
- `sync` stages this device's folder and scans only the lines that staging adds (`git diff --cached -U0`, so rows an aborted run left uncommitted are scanned too, and a scan costs the same however large the history is) with `gitleaks` before committing. It stops, with nothing left staged, on a finding, on binary data or on a scan error. Without gitleaks on PATH it commits nothing and stops; set `CM_SYNC_NO_GITLEAKS=1` to publish unscanned on a device that cannot install it (each such run warns). Tombstone keys (cm-sync's own row hashes) are never flagged. For any other finding, a terminal run asks whether it is a false positive; a yes stores the rule and a SHA-256 of the match (never the match itself) in `gitleaks-allowed.keys` in the state dir, so that finding no longer blocks a sync on this device even when its line moves. Hook runs have no terminal, so they abort and list the findings.
- Memory notes sync too. Before each pull, `sync` commits changed notes (top-level `*.md`, `unslop-voice/`, `.gitattributes`) in their own `memory: <device> +added ~changed -deleted` commit, so the pull has none of them to stash. It first keeps `MEMORY.md` in step with the files: a line is added for an unindexed note (from its `description`) and dropped when its file is gone; lines that stay are never rewritten. Frontmatter problems (missing name, description or type, name not matching the file, a type outside user/feedback/project/reference) and duplicate index lines print a warning. A gitleaks finding in a note blocks the commit like one in a device folder. Add `MEMORY.md merge=union` to the memory repo's `.gitattributes` so two devices adding index lines don't conflict.
- Nothing else in the memory repo is staged: the device commit takes only this device's folder.
- One run at a time: `export`, `import` and `sync` take a lock (`cm-sync.lock` in the state dir), so two sessions' hooks that fire together run one after the other. A run that has waited 30 seconds for the lock stops without changing anything. A git command that loses `.git/index.lock` to another git process (an editor, a `git status`) is retried for about five seconds before the run fails.
- cm-sync keeps the memory repo packed. Each device commit stores a full new copy of every jsonl file that grew, and git's own auto gc counts loose objects rather than bytes, so it never fires and `.git` grows by gigabytes. Each `sync` sets `fetch.unpackLimit=1` and `transfer.unpackLimit=1` (fetches stay packed) and `gc.auto=0` (no detached gc racing the run lock) in the repo's local config, and runs `git gc` under the lock once loose objects grow 256 MB past what the last gc left behind (`cm-sync.looseFloor` in the repo config). That leftover is unreachable objects, for example blobs a `pull --rebase` orphaned, which gc keeps for two weeks.
- A failed run is never silent. The hooks end in `|| true`, so cm-sync records each export, import and sync run in `last-run.json` in the state dir. While the last run failed or was cut off (a hook timeout kills it mid-run), every later run prints one `⚠ cm-sync:` line to stdout, even with `--quiet`, so the next SessionStart hook shows it in the session. `cm-sync status` shows the full error. A run that finishes cleanly clears it.
- A pull cut off mid-rebase leaves `.git/rebase-merge/` holding only its autostash, and every later pull fails on it. Before pulling, cm-sync finds that state, runs `git rebase --quit` (the autostash stays in `git stash list`) and carries on. A rebase with its own state (`head-name`) may be someone's work in progress, so cm-sync stops and leaves it alone.
- On a repo with gigabytes of loose objects (an install that predates the packing above), run `git -C ~/.claude-memory gc` once by hand first: packing 6 GB took 2.5 minutes on the PC, more than the 120-second SessionEnd hook allows.
- Format 3 splits every log into segments so no file nears GitHub's 100 MB limit. A device folder holds `<name>.jsonl` (written by format 2, never touched again) followed by `observations.0001.jsonl`, `observations.0002.jsonl`, … (same for `sessions`, `summaries`, `prompts`, `work_state`, `tombstones` and `work-view`). New lines go to the newest numbered file, and a new one opens when it would pass 25 MB (`SEGMENT_BYTES`). Readers read the old file first, then the segments by number, so the last line per row still wins. The first export after updating writes `*.0001.jsonl` next to the old files and rewrites nothing. Update cm-sync on every device before any of them syncs: a cm-sync that finds a device folder or manifest with a newer `format` skips it on import and refuses to export into it, and it reads format 1 and 2 folders (including the old `work-view/` snapshot folder) as before.
- Local state (device id, imported/published/tombstoned keys) lives in `~/.local/state/cm-sync/` (`%USERPROFILE%\.local\state\cm-sync` on Windows).
- Files are written with LF line endings on every platform, so a Windows device's export is byte-identical to a Mac's.

If a secret reaches a commit anyway, deleting the row is not enough: rewrite the memory repo's history and re-clone it on every device.

```bash
git -C ~/.claude-memory filter-repo --path claude-mem/devices/<device-id>/<file> --invert-paths
git -C ~/.claude-memory push --force
```

## Rebuilding an old history

Repos written by cm-sync 1 hold a rewritten copy of every file in nearly every commit. `tools/rebuild_history.py` replays such a history onto a new branch as append-only commits: hand-made commits keep their message, dates and files, and the sync commits collapse to one per device per day. `tools/verify_rebuild.py` proves the result holds the same live rows, tombstones, work-view entities and notes as the old branch, and that no `*.jsonl` file ever loses a line. Raw prompts that the old tip no longer publishes are not replayed. It rebuilds format 2 (single-file) history and stops on a source that holds format 3 segments. Only the new branch is written, so run both on a throwaway clone first:

```bash
python3 tools/rebuild_history.py ~/.claude-memory --source main --dest rebuilt
python3 tools/verify_rebuild.py ~/.claude-memory main rebuilt   # exit 1 on any difference
```

Publishing the branch is a force-push: stop every device's sync first, then re-clone the memory repo on the other devices.

## Growth simulation

`tools/simulate_growth.py` runs one synthetic device through many syncs in format 2 and format 3 and prints the largest file, seconds per sync and gitleaks seconds per sync. It exits 1 when a format 3 file passes the segment cap or the format 3 gitleaks time grows with history:

```bash
python3 tools/simulate_growth.py --syncs 40 --mb 0.5 --cap-mb 4 --gitleaks-every 5
```

## Tests

```bash
python3 -I -m unittest discover -s ~/Projects/cm-sync -p 'test_*.py'   # `py -3` instead of python3 on Windows
```
