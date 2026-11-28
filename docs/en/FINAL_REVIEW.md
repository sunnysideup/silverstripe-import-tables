# Final review

## ⚠️ Upgrade work still to do
- `src/MoveTablesFromOldToNewDatabase.php`: `checkSuccess()` calls itself at the end (infinite recursion). It is not called anywhere and I left it unchanged. It is not caused by the SS6 upgrade.
- `composer.json`: the task uses `SilverStripe\Versioned\Versioned` but `silverstripe/versioned` is not required directly. Consider adding it.

No other SS5-style code, leftovers or critical security issues were found. Table and field names come from config, not user input. Values are bound with prepared statements.
