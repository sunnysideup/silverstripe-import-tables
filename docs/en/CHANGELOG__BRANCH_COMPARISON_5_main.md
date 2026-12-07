# Breaking changes: 5 -> main

Compared: `5` (a23d672) -> `main` (bbbfd39), generated 2026-12-07.

## Summary

The module now requires Silverstripe framework 6 and admin 3 (plus versioned 3). `MoveTablesFromOldToNewDatabase` is ported to the Silverstripe 6 `BuildTask` API, so its entry point, config and output behave differently.

## Breaking changes

### PHP

- `Sunnysideup\ImportTables\MoveTablesFromOldToNewDatabase::run($request)` is removed. It is replaced by `protected execute(InputInterface $input, PolyOutput $output): int`, which returns `Command::SUCCESS`. Any subclass or caller that overrides or calls `run()` must be changed to `execute()`.
- New public method `getOptions(): array` returns `[]`. Subclasses that define their own `getOptions()` must match this signature.
- Property `$title` is now typed (`protected string $title`). `$description` is now `protected static string $description`. Subclasses that redeclare these without the types or the `static` keyword will cause a fatal error.
- `private static $segment` is removed. It is replaced by `protected static string $commandName` with the same value, `move-tables-from-old-to-new-database`. The task is no longer run through `dev/tasks/...` or the old segment config. Run it with the Silverstripe 6 CLI (`sake tasks:move-tables-from-old-to-new-database`). Update any scripts, cron jobs or links.
- `protected $enabled` is replaced by `private static bool $is_enabled`. Config or subclasses that set `enabled` no longer have any effect. Use the `is_enabled` config instead.
- Output is now written through `PolyOutput` (new property `$polyOutput`) instead of `DB::alteration_message()` and `echo`. Message styling and format change. Any helper method that runs before `execute()` sets `$polyOutput` will fail, because the property is null until then.
- `findCommonFields()` now throws `RuntimeException` instead of calling `user_error(..., E_USER_ERROR)` when the "fields to include" config does not match the table fields. Code that handled the old error must now catch the exception.
- The row-count verification method no longer calls `$this->checkSuccess($tableName)`. If a subclass relies on that call, it no longer runs (unconfirmed whether `checkSuccess()` still exists).

### Composer

- `silverstripe/framework` changes from `^5.0` to `^6.3.10`.
- `silverstripe/admin` changes from `^2.0` to `^3.0`.
- `silverstripe/versioned` `^3.0` is a new requirement. The class already used `Versioned`.
- Sites must be on Silverstripe 6 (and its minimum PHP version) before switching.
