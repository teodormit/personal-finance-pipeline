# Errors Log

Approaches that took more than 2 attempts: what didn't work, what worked, note for next time.

---

## 2026-12-27 — Scripted file edits from a bash heredoc

- **Didn't work:** inside `python - <<'EOF'`, writing `newline="\\n"` (escaped for an inner string) passed a literal backslash-n to `write_text`, which raised `ValueError: illegal newline value` — after the file was opened for writing, so `tests/test_incremental_load.py` was left empty. Restored with `git restore`.
- **Worked:** put the edit script in a scratchpad `.py` file (no shell escaping layer) and run it.
- **Note for next time:** for multi-line replacements, write the script to a file, or use the Edit tool; check `git diff --stat` after any scripted write.
