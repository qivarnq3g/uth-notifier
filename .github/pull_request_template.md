## Summary

Describe what changed and why.

## Related issues

Link related issues using English closing keywords when applicable (for example `Closes #123` or `Refs #123`).

## Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Documentation
- [ ] Classifier or source configuration
- [ ] Deployment or CI
- [ ] Refactoring

## Verification

Check the commands you ran locally and note any skipped checks or constraints:

- [ ] `scripts/check-publication.ps1`
- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `cargo test --workspace`
- [ ] `scripts/test-integration.ps1` (required for PostgreSQL storage or migration changes)
- [ ] `apps/browser-agent` tests, typecheck, and build (required for browser agent changes)
- [ ] `cargo run -p uth-agent -- evaluate-classifier` (required for classifier rule or fixture changes)

## Checklist

- [ ] Changes stay scoped, preserve versioned contracts, and update documentation for intentional behavior changes.
- [ ] Any SQLx migration is backward-compatible and uses LF line endings.
- [ ] No `.env`, deployment secrets, production configuration, raw crawler output, Telegram payloads, payment payloads, or build artifacts are included.
- [ ] Accessibility impact was considered for any user-facing message, web route, or documentation change.
