<?php

namespace Sunnysideup\ImportTables;

use Exception;
use mysqli;
use SilverStripe\Core\Config\Config;
use SilverStripe\Core\Environment;
use SilverStripe\Core\Injector\Injector;
use SilverStripe\Dev\BuildTask;
use SilverStripe\PolyExecution\PolyOutput;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use SilverStripe\ORM\Connect\MySQLDatabase;
use SilverStripe\ORM\DB;
use SilverStripe\Versioned\Versioned;

class MoveTablesFromOldToNewDatabase extends BuildTask
{
    protected string $title = 'Move Tables From Old To New Database';

    protected static string $description = 'Move tables from old database to new database';

    protected static string $commandName = 'move-tables-from-old-to-new-database';

    // @TODO (SS6 upgrade) the $enabled property was replaced by the is_enabled config in SS6
    private static bool $is_enabled = true;

    protected ?PolyOutput $polyOutput = null;

    protected string $userNameOldDB;
    protected string $passwordOldDB;
    protected string $databaseNameOldDB;
    protected string $databaseHostOldDB;
    protected string $userNameNewDB;
    protected string $passwordNewDB;
    protected string $databaseNameNewDB;
    protected string $databaseHostNewDB;

    private static array $classes_to_move = [];

    private static array $tables_to_move = [];

    /**
     * @var array
     */
    private static array $tables_to_skip = [];

    /**
     * ```php
     *         'MyTable' => [
     *            'Field1',
     *            'Field2',
     *        ],
     * ```
     * @var array
     */
    private static array $fields_to_skip = [];

    /**
     * ```php
     *         'MyTable' => [
     *            'Field1',
     *            'Field2',
     *        ],
     * ```
     * @var array
     */
    private static array $fields_to_include = [];

    /**
     * ```php
     *        '1',
     *        '2',
     *        '3',
     * ```
     * @var array
     */
    private static array $old_ids_to_include = [];

    /**
     * ```php
     *        '1',
     *        '2',
     *        '3',
     * ```
     * @var array
     */
    private static array $old_ids_to_exclude = [];

    /**
     * ```php
     *        'OldClassName' => 'NewClassName',
     * ```
     * @var array
     */
    private static array $class_names_to_fix = [];


    private static array $character_replacement = [];

    private static bool $update_rather_than_replace = false;

    private static array $always_update = [];

    private static array $always_replace = [];

    public function getOptions(): array
    {
        return [];
    }

    protected function execute(InputInterface $input, PolyOutput $output): int
    {
        $this->polyOutput = $output;
        $this->setDbConfigsFromEnv();
        $classes = (array) $this->Config()->get('classes_to_move');
        foreach ($classes as $class) {
            $tables = $this->getTablesForClassName($class);
            foreach ($tables as $tableName) {
                $this->moveTable($tableName);
            }
        }
        $tableNames = (array) $this->Config()->get('tables_to_move');
        foreach ($tableNames as $tableName) {
            $this->moveTable($tableName);
        }

        return Command::SUCCESS;
    }

    protected function setDbConfigsFromEnv()
    {
        $this->databaseHostOldDB = Environment::getEnv('SS_DATABASE_SERVER_OLD_DB') ?: 'localhost';
        $this->userNameOldDB = Environment::getEnv('SS_DATABASE_USERNAME_OLD_DB');
        $this->passwordOldDB = Environment::getEnv('SS_DATABASE_PASSWORD_OLD_DB');
        $this->databaseNameOldDB = Environment::getEnv('SS_DATABASE_NAME_OLD_DB');
        if (! $this->databaseHostOldDB || ! $this->userNameOldDB || ! $this->passwordOldDB || ! $this->databaseNameOldDB) {
            throw new Exception(
                '
                Please provide all the required database configurations for the old database:
                    SS_DATABASE_SERVER_OLD_DB,
                    SS_DATABASE_USERNAME_OLD_DB,
                    SS_DATABASE_PASSWORD_OLD_DB,
                    SS_DATABASE_NAME_OLD_DB'
            );
        }
        $this->databaseHostNewDB = Environment::getEnv('SS_DATABASE_SERVER') ?: 'localhost';
        $this->userNameNewDB = Environment::getEnv('SS_DATABASE_USERNAME');
        $this->passwordNewDB = Environment::getEnv('SS_DATABASE_PASSWORD');
        $this->databaseNameNewDB = Environment::getEnv('SS_DATABASE_NAME');
        if (! $this->databaseHostNewDB || ! $this->userNameNewDB || ! $this->passwordNewDB || ! $this->databaseNameNewDB) {
            throw new Exception('
                Please provide all the required database configurations for the new database:
                SS_DATABASE_SERVER, SS_DATABASE_USERNAME, SS_DATABASE_PASSWORD, SS_DATABASE_NAME
            ');
        }
    }
    protected function moveTable(string $tableName): void
    {
        $this->polyOutput->writeln("Moving $tableName");

        if ($this->shouldSkipTable($tableName)) {
            return;
        }

        [$oldExists, $newExists] = $this->checkTableExistence($tableName);

        if ($oldExists && $newExists) {

            $this->truncateTable($tableName);

            $commonFields = $this->findCommonFields($tableName);

            if (empty($commonFields)) {
                $this->polyOutput->writeln("... No matching fields found between the old and new table for: $tableName");
                return;
            }

            $rows = $this->fetchOldTableData($tableName, $commonFields);
            if (empty($rows)) {
                $this->polyOutput->writeln('... No data found in the old table.');
                return;
            }

            $fieldTypes = $this->fetchFieldTypes($tableName);
            $allowedEnumValues = $this->getAllowedEnumValues($tableName);

            $count = $this->insertOrUpdateRowsIntoNewTable($tableName, $commonFields, $rows, $fieldTypes, $allowedEnumValues);

            $this->polyOutput->writeln("... Moved $count rows successfully from $tableName");
        } elseif (!$oldExists) {
            $this->polyOutput->writeln("Table $tableName does not exist in the old database.");
        } elseif (!$newExists) {
            throw new Exception("Table $tableName does not exist in the new database.");
        }
    }

    protected function shouldSkipTable(string $tableName): bool
    {
        $tablesToSkip = $this->Config()->get('tables_to_skip');
        if (in_array($tableName, $tablesToSkip)) {
            $this->polyOutput->writeln("... Skipping $tableName");
            return true;
        }
        return false;
    }

    protected function checkTableExistence(string $tableName): array
    {
        $oldExists = $this->doesTableExist('old', $tableName);
        $newExists = $this->doesTableExist('new', $tableName);
        return [$oldExists, $newExists];
    }

    protected function findCommonFields(string $tableName): array
    {
        $fieldsToSkip = $this->Config()->get('fields_to_skip');
        $fieldsToInclude = $this->Config()->get('fields_to_include');
        $oldFields = $this->getTableFields('old', $tableName);
        $newFields = $this->getTableFields('new', $tableName);
        $commonFields = array_intersect($oldFields, $newFields);
        if (isset($fieldsToInclude[$tableName]) && is_array($fieldsToInclude[$tableName]) && count($fieldsToInclude[$tableName])) {
            $diff = array_diff($fieldsToInclude[$tableName], $commonFields);
            if (!empty($diff)) {
                throw new \RuntimeException("... Mismatch for fields to include for $tableName: " . implode(', ', $diff));
            }
            $commonFields = array_intersect($commonFields, $fieldsToInclude[$tableName]);
        }
        if (isset($fieldsToSkip[$tableName])) {
            $commonFields = array_diff($commonFields, $fieldsToSkip[$tableName]);
        }

        return $commonFields;
    }

    protected function fetchOldTableData(string $tableName, array $commonFields): array
    {
        [$host, $username, $password, $database] = $this->getDbConfig('old');
        $oldDBConnection = new mysqli($host, $username, $password, $database);
        $oldDBConnection->set_charset(Config::inst()->get(MySQLDatabase::class, 'connection_charset'));
        if ($oldDBConnection->connect_error) {
            throw new Exception('Old DB Connection failed: ' . $oldDBConnection->connect_error);
        }

        $fieldList = '`' . implode('`, `', $commonFields) . '`';
        $query = "SELECT $fieldList FROM `$tableName`";
        $result = $oldDBConnection->query($query);
        if (!$result) {
            $oldDBConnection->close();
            throw new Exception('Error fetching data from old table: ' . $oldDBConnection->error);
        }

        $rows = $result->fetch_all(MYSQLI_ASSOC);
        $result->free();
        $oldDBConnection->close();

        return $rows;
    }

    protected function fetchFieldTypes(string $tableName): array
    {
        [$host, $username, $password, $database] = $this->getDbConfig('new');
        $oldDBConnection = new mysqli($host, $username, $password, $database);

        $query = "SHOW COLUMNS FROM `$tableName`";
        $result = $oldDBConnection->query($query);
        if (!$result) {
            $oldDBConnection->close();
            throw new Exception('Error fetching field types: ' . $oldDBConnection->error);
        }

        $fieldTypes = [];
        while ($field = $result->fetch_assoc()) {
            $fieldTypes[$field['Field']] = $field['Type'];
        }
        $result->free();
        $oldDBConnection->close();

        return $fieldTypes;
    }

    protected function getAllowedEnumValues(string $tableName): array
    {
        [$host, $username, $password, $database] = $this->getDbConfig('new');
        $newDBConnection = new mysqli($host, $username, $password, $database);

        $query = "SHOW COLUMNS FROM `$tableName` WHERE Field = 'ClassName'";
        $result = $newDBConnection->query($query);
        if (!$result) {
            $newDBConnection->close();
            throw new Exception('Error fetching enum values: ' . $newDBConnection->error);
        }

        $enumRow = $result->fetch_assoc();
        $result->free();

        if (isset($enumRow['Type']) && preg_match("/^enum\((.*)\)$/", $enumRow['Type'], $matches)) {
            return array_map(fn($value) => trim($value, "'"), explode(',', $matches[1]));
        }

        return [];
    }
    protected function insertOrUpdateRowsIntoNewTable(
        string $tableName,
        array $commonFields,
        array $rows,
        array $fieldTypes,
        array $allowedEnumValues
    ): int {
        // Counter for successfully processed rows
        $count = 0;
        // Load mappings for fixing ClassName values and character replacements
        $classesToFix = $this->Config()->get('class_names_to_fix');
        $charReplacements = $this->Config()->get('character_replacement');
        // Get new database connection details
        [$host, $username, $password, $database] = $this->getDbConfig('new');

        // Establish MySQL connection
        $db = new mysqli($host, $username, $password, $database);
        $db->set_charset(
            Config::inst()->get(MySQLDatabase::class, 'connection_charset')
        );
        if ($db->connect_error) {
            throw new Exception('New DB connection failed: ' . $db->connect_error);
        }

        $idField = 'ID';
        // Prepare comma-separated field list for INSERT
        $fieldList = '`' . implode('`, `', $commonFields) . '`';
        // Start a transaction for batch safety
        $db->begin_transaction();
        // Determine if we should update existing rows or always insert
        $shouldUpdate = $this->updateRatherThanReplace($tableName);

        try {
            foreach ($rows as $row) {
                // --- Prepare base values and types for binding ---
                $values = [];
                $types  = '';

                foreach ($commonFields as $field) {
                    // Fetch the raw value or null
                    $value = $row[$field] ?? null;

                    // For ClassName, enforce valid enum
                    if ($field === 'ClassName') {
                        $value = $classesToFix[$value] ?? $value;
                        if (!in_array($value, $allowedEnumValues, true)) {
                            $value = $allowedEnumValues[0] ?? '';
                        }
                    }

                    // Apply any character replacements
                    foreach ($charReplacements as $search => $replace) {
                        $value = str_replace($search, $replace, (string) $value);
                    }

                    // Map the field type to mysqli bind type and collect value
                    $types   .= $this->mapFieldTypeToBindType(
                        $fieldTypes[$field] ?? ''
                    );
                    $values[] = $value;
                }

                // --- Determine if this row already exists for UPDATE ---
                $isUpdate = false;
                if ($shouldUpdate && isset($row[$idField])) {
                    $checkSql  = "SELECT COUNT(*) FROM `$tableName` WHERE `$idField` = ?";
                    $checkStmt = $db->prepare($checkSql);
                    if (! $checkStmt) {
                        throw new Exception('Error preparing check: ' . $db->error);
                    }
                    $checkStmt->bind_param('i', $row[$idField]);
                    $checkStmt->execute();
                    $checkStmt->bind_result($exists);
                    $checkStmt->fetch();
                    $checkStmt->close();

                    $isUpdate = (bool) $exists;
                }

                if ($isUpdate) {
                    // --- Build and execute UPDATE statement ---
                    $setFields = array_filter(
                        $commonFields,
                        fn($f) => $f !== $idField
                    );
                    $setSql = implode(
                        ', ',
                        array_map(fn($f) => "`$f` = ?", $setFields)
                    );
                    $sql = "UPDATE `$tableName` SET $setSql WHERE `$idField` = ?";

                    // Rebuild types/values: first non-ID fields, then ID for WHERE clause
                    $updateValues = [];
                    $updateTypes  = '';
                    foreach ($setFields as $field) {
                        $updateTypes   .= $this->mapFieldTypeToBindType(
                            $fieldTypes[$field] ?? ''
                        );
                        $updateValues[] = $row[$field] ?? null;
                    }
                    $updateTypes   .= 'i';
                    $updateValues[] = $row[$idField];

                    $stmt = $db->prepare($sql);
                    if (! $stmt) {
                        throw new Exception('Error preparing update: ' . $db->error);
                    }

                    // Bind parameters by reference
                    $refs = [];
                    foreach ($updateValues as $i => &$val) {
                        $refs[$i] = &$val;
                    }
                    array_unshift($refs, $updateTypes);
                    call_user_func_array([$stmt, 'bind_param'], $refs);
                } else {
                    // --- Build and execute INSERT statement ---
                    $placeholders = implode(
                        ', ',
                        array_fill(0, count($commonFields), '?')
                    );
                    $sql = "INSERT INTO `$tableName` ($fieldList) VALUES ($placeholders)";

                    $stmt = $db->prepare($sql);
                    if (! $stmt) {
                        throw new Exception('Error preparing insert: ' . $db->error);
                    }

                    // Bind parameters by reference
                    $refs = [];
                    foreach ($values as $i => &$val) {
                        $refs[$i] = &$val;
                    }
                    array_unshift($refs, $types);
                    call_user_func_array([$stmt, 'bind_param'], $refs);
                }

                // Execute the prepared statement
                if (! $stmt->execute()) {
                    throw new Exception('Error executing statement: ' . $stmt->error);
                }
                $stmt->close();
                $count++;
            }

            // Commit all changes if every row succeeded
            $db->commit();
        } catch (Exception $e) {
            // Rollback on any error
            $db->rollback();
            $db->close();
            throw $e;
        }

        // Close connection and return processed count
        $db->close();
        return $count;
    }



    public function checkSuccess(string $tableName)
    {
        [$hostOldDB, $usernameOldDB, $passwordOldDB, $databaseOldDB] = $this->getDbConfig('old');
        [$hostNewDB, $usernameNewDB, $passwordNewDB, $databaseNewDB] = $this->getDbConfig('new');

        // Connect to the new database
        $newDBConnection = new mysqli($hostNewDB, $usernameNewDB, $passwordNewDB, $databaseNewDB);
        if ($newDBConnection->connect_error) {
            throw new Exception('New DB Connection failed: ' . $newDBConnection->connect_error);
        }

        // Fetch row count from the old table
        $oldRowCountQuery = "SELECT COUNT(*) AS rowCount FROM `$tableName`";
        $oldDBConnection = new mysqli($hostOldDB, $usernameOldDB, $passwordOldDB, $databaseOldDB);
        if ($oldDBConnection->connect_error) {
            throw new Exception('Old DB Connection failed: ' . $oldDBConnection->connect_error);
        }
        $oldRowCountResult = $oldDBConnection->query($oldRowCountQuery);
        if (!$oldRowCountResult) {
            throw new Exception('Error fetching row count from old table: ' . $oldDBConnection->error);
        }
        $oldRowCount = $oldRowCountResult->fetch_assoc()['rowCount'];
        $oldRowCountResult->free();
        $oldDBConnection->close();

        // Fetch row count from the new table
        $newRowCountQuery = "SELECT COUNT(*) AS rowCount FROM `$tableName`";
        $newRowCountResult = $newDBConnection->query($newRowCountQuery);
        if (!$newRowCountResult) {
            throw new Exception('Error fetching row count from new table: ' . $newDBConnection->error);
        }
        $newRowCount = $newRowCountResult->fetch_assoc()['rowCount'];
        $newRowCountResult->free();

        // Compare the row counts
        if ($oldRowCount !== $newRowCount) {
            throw new Exception("Row count mismatch for `$tableName`. Old table: $oldRowCount rows, New table: $newRowCount rows.");
        }

        $this->polyOutput->writeln("Row count verification passed for `$tableName`. Old table: $oldRowCount rows, New table: $newRowCount rows.");
        $this->checkSuccess($tableName);
    }



    // Helper to map MySQL field types to bind_param types
    public function mapFieldTypeToBindType(string $fieldType): string
    {
        if (stripos($fieldType, 'int') !== false) {
            return 'i'; // Integer
        } elseif (stripos($fieldType, 'float') !== false || stripos($fieldType, 'double') !== false || stripos($fieldType, 'decimal') !== false) {
            return 'd'; // Double
        } elseif (stripos($fieldType, 'blob') !== false || stripos($fieldType, 'binary') !== false) {
            return 'b'; // Blob
        } else {
            return 's'; // String
        }
    }

    protected function getTableFields(string $oldOrNew, string $tableName): array
    {
        [$host, $username, $password, $database] = $this->getDbConfig($oldOrNew);
        // Create a new MySQLi connection
        $mysqli = new mysqli($host, $username, $password, $database);

        // Check the connection
        if ($mysqli->connect_error) {
            throw new Exception('Connection failed: ' . $mysqli->connect_error);
        }

        // Prepare the query to describe the table
        $query = 'DESCRIBE `' . $mysqli->real_escape_string($tableName) . '`';
        $result = $mysqli->query($query);

        if (!$result) {
            throw new Exception('Query failed: ' . $mysqli->error);
        }

        // Fetch field names
        $fields = [];
        while ($row = $result->fetch_assoc()) {
            $fields[] = $row['Field'];
        }

        // Free result and close connection
        $result->free();
        $mysqli->close();

        return $fields;
    }

    protected function truncateTable(string $tableName): bool
    {
        if ($this->updateRatherThanReplace($tableName)) {
            $this->polyOutput->writeln("... Updating $tableName");
            return true;
        }
        $this->polyOutput->writeln("... Truncating $tableName");
        DB::query('TRUNCATE TABLE "' . $tableName . '"');

        return true;
    }

    public function doesTableExist(string $oldOrNew, string $tableName): bool
    {
        // Connect to the database
        [$host, $username, $password, $database] = $this->getDbConfig($oldOrNew);
        $mysqli = new mysqli($host, $username, $password, $database);

        // Check for connection errors
        if ($mysqli->connect_error) {
            die('Connection failed: ' . $mysqli->connect_error);
        }

        // Prepare the query to check if the table exists
        $query = 'SELECT TABLE_NAME
              FROM INFORMATION_SCHEMA.TABLES
              WHERE TABLE_SCHEMA = ?
                AND TABLE_NAME = ?';

        $stmt = $mysqli->prepare($query);

        if (!$stmt) {
            // Handle query preparation error
            die('Query preparation failed: ' . $mysqli->error);
        }

        // Bind parameters
        $stmt->bind_param('ss', $database, $tableName);

        // Execute the query
        $stmt->execute();

        // Store the result
        $stmt->store_result();

        // Check if the table exists
        $exists = $stmt->num_rows > 0;

        // Close the statement and connection
        $stmt->close();
        $mysqli->close();

        return $exists;
    }


    protected function getDbConfig(string $oldOrNew)
    {
        switch ($oldOrNew) {
            case 'old':
                return [$this->databaseHostOldDB, $this->userNameOldDB, $this->passwordOldDB, $this->databaseNameOldDB];
            case 'new':
                return [$this->databaseHostNewDB, $this->userNameNewDB, $this->passwordNewDB, $this->databaseNameNewDB];
            default:
                throw new Exception('Invalid argument. Use "old" or "new".');
        }
    }

    protected function updateRatherThanReplace(string $tableName): bool
    {
        $generallyUpdate = $this->Config()->get('update_rather_than_replace');
        $alwaysUpdate = $this->Config()->get('always_update');
        $alwaysReplace = $this->Config()->get('always_replace');
        if ($generallyUpdate) {
            if (!empty($alwaysReplace) && in_array($tableName, $alwaysReplace)) {
                return false;
            }
            return true;
        }
        if (in_array($tableName, $alwaysUpdate)) {
            return true;
        }
        return false;
    }

    protected function getTablesForClassName(string $className): array
    {
        $tables = [];
        $tables[] = $className::config()->get('table_name');
        $tables = array_merge($tables, $this->addVersionedTables($className));
        $parentClasses = class_parents($className);
        foreach ($parentClasses as $parentClass) {
            $tables[] = $parentClass::config()->get('table_name');
            $tables = array_merge($tables, $this->addVersionedTables($parentClass));
        }
        return array_unique(array_filter($tables));
    }

    protected function addVersionedTables(string $className): array
    {
        $tables = [];

        if ($className::has_extension(Versioned::class)) {
            $tableName = $className::config()->get('table_name');
            $appendi = ['Live', 'Versions'];
            foreach ($appendi as $appendix) {
                $tables[] =  $tableName . '_' . $appendix;
            }
        }
        return $tables;
    }
}
