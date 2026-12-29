# Errors Log

Approaches that took more than 2 attempts: what didn't work, what worked, note for next time.

---

## 2026-12-27 — Scripted file edits from a bash heredoc

- **Didn't work:** inside `python - <<'EOF'`, writing `newline="\\n"` (escaped for an inner string) passed a literal backslash-n to `write_text`, which raised `ValueError: illegal newline value` — after the file was opened for writing, so `tests/test_incremental_load.py` was left empty. Restored with `git restore`.
- **Worked:** put the edit script in a scratchpad `.py` file (no shell escaping layer) and run it.
- **Note for next time:** for multi-line replacements, write the script to a file, or use the Edit tool; check `git diff --stat` after any scripted write.

## 2026-12-29 — Tableau MCP: creating calcs or sheets failed with "instance is not responding"

- **Didn't work:** `author-calc` and template sheets on the 4.5 MB workbook, four attempts. Reads and health checks were fine. The server is busy for about 7 seconds, Tableau closes the idle connection, and the next call uses the dead one. `run-dashboard-batch` also refused twice with "workbook changed before the authoring write".
- **Worked:** `C:/Code Repos/tableau-mcp/launch.mjs` now opens a fresh connection for every local call. For dashboards: `add-dashboard`, edit its XML, then `apply-dashboard`.
- **Note for next time:** keep that wrapper when updating the server. Edit existing sheets (3-5 s) rather than creating new ones (about 40 s), one change at a time, with at most two Tableau windows open. Undo does not reverse edits, so work on a copy.
