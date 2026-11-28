# Upgrade to Silverstripe CMS 6

## Requirements

⚠️ BREAKING CHANGE: Update your constraints:

- `silverstripe/framework`: `^5.0` → `^6.0`
- `silverstripe/admin`: `^2.0` → `^3.0`

SS5 is no longer supported by this module.

**🚨 CRITICAL REVIEW REQUIRED: `MoveTablesFromOldToNewDatabase` uses `SilverStripe\Versioned\Versioned`, but `silverstripe/versioned` is not in `composer.json`. It only works if another package pulls it in. Add `silverstripe/versioned` to `require`.**

## `MoveTablesFromOldToNewDatabase` build task

### Running the task

⚠️ BREAKING CHANGE: The task is now a Symfony console command (SS6 `BuildTask`).

- `$segment` is replaced by `protected static string $commandName` (same value: `move-tables-from-old-to-new-database`).
- Run it from the CLI, e.g. `vendor/bin/sake tasks:move-tables-from-old-to-new-database`, instead of browsing to `/dev/tasks/move-tables-from-old-to-new-database`. Update any scripts, cron jobs or deployment steps that call the old URL or `sake dev/tasks/...`.

### Subclasses and overrides

⚠️ BREAKING CHANGE: If you extend this task, update your code:

- `run($request)` is removed. Override `execute(InputInterface $input, PolyOutput $output): int` instead. The task returns `Command::SUCCESS`.
- Add `getOptions(): array` (currently returns `[]`; the task has no CLI options).
- `$title` is now typed: `protected string $title`.
- `$description` is now `protected static string $description`.
- `$enabled` is replaced by `private static bool $is_enabled = true`. To disable the task, set `is_enabled: false` in YAML config.

**🚨 CRITICAL REVIEW REQUIRED: The code has a `@TODO (SS6 upgrade)` comment next to `$is_enabled`. Confirm that the `is_enabled` config is honoured by your SS6 version and remove the comment.**

### Output and error handling

- `DB::alteration_message()` and `echo` are replaced by `$this->polyOutput->writeln()`. The old `created` / `error` / `notice` styling is gone, so errors and warnings now look the same as normal output.
- `$this->polyOutput` is `null` until `execute()` runs. Any subclass or external code that calls `moveTable()`, `truncateTable()` and similar methods directly must set it first.
- ⚠️ BREAKING CHANGE: An invalid `fields_to_include` config now throws `\RuntimeException` instead of calling `user_error(..., E_USER_ERROR)`. Catch the exception if you relied on the old behaviour.

**🚨 CRITICAL REVIEW REQUIRED: `execute()` always returns `Command::SUCCESS`. Tables with no matching fields (previously shown as errors) and missing old tables are only logged, so CI and cron jobs will not detect partial failures. Check the output manually, or add failure exit codes.**

## Known issues (not caused by the upgrade)

**🚨 CRITICAL REVIEW REQUIRED: `checkSuccess()` calls itself at the end, which causes infinite recursion. It is called from the row-count verification step (`$this->checkSuccess($tableName)`), so test a full run before using this on real data. Fix it before relying on the task.**

## Other

- `.agents/` is added to `.gitignore`.
- `composer.json` was reformatted (4-space indent). No other changes.
