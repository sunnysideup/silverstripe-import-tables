# Import Tables from Previous Version of Project

[![Build Status](https://travis-ci.org/sunnysideup/silverstripe-import-tables.svg?branch=master)](https://travis-ci.org/sunnysideup/silverstripe-import-tables)
[![Scrutinizer Code Quality](https://scrutinizer-ci.com/g/sunnysideup/silverstripe-import-tables/badges/quality-score.png?b=master)](https://scrutinizer-ci.com/g/sunnysideup/silverstripe-import-tables/?branch=master)
[![codecov.io](https://codecov.io/github/sunnysideup/silverstripe-import-tables/coverage.svg?branch=master)](https://codecov.io/github/sunnysideup/silverstripe-import-tables?branch=master)

[![Latest Stable Version](https://poser.pugx.org/sunnysideup/import-tables/version)](https://packagist.org/packages/sunnysideup/import-tables)
[![License](https://poser.pugx.org/sunnysideup/import-tables/license)](https://packagist.org/packages/sunnysideup/import-tables)
[![Monthly Downloads](https://poser.pugx.org/sunnysideup/import-tables/d/monthly)](https://packagist.org/packages/sunnysideup/import-tables)

## TL;DR

Set up your credentials in your .env file like this:

```yml
# old database details to transfer data
SS_DATABASE_NAME_OLD_DB="old_db"
SS_DATABASE_SERVER_OLD_DB="localhost"
SS_DATABASE_USERNAME_OLD_DB="old_db_user"
SS_DATABASE_PASSWORD_OLD_DB="old_db_password"
```

Set up your schema in a yml file like this:

```yml
---
Name: app_import_tables
---
Sunnysideup\ImportTables\MoveTablesFromOldToNewDatabase:
  classes_to_move:
    - MyClassOne
    - MyClassTwo
  tables_to_move:
    - MyTableOne
    - MyTableTwo
    - MyOtherTable
  tables_to_skip:
    - MyTableThree
    - MyTableFour
  fields_to_skip:
    MyTableOne:
      - FieldOne
      - FieldTwo
  update_rather_than_replace: true
  always_update:
    - MyTableTwo
  always_replace:
    - MyOtherTable

```

then run the following task from the command line:

```bash
vendor/bin/sake dev/tasks/move-tables-from-old-to-new-database
```

## Requirements

See [composer.json](composer.json) for details.

### Suggested modules

See [composer.json](composer.json) for details.

## Installation

```shell
composer require sunnysideup/import-tables
```

### Configuration

In the `_config` folder you will find the `import-tables.yml.example`
file that shows options for the configuration of this module.

We recommend that you:

1. copy these `import-tables.yml.example` files into your
   `app/_config` folder (where available - otherwise search for `private static $` in the module to see what can be configured)
2. remove the .example extension,
3. delete the lines you do not care about, and
4. adjust the configurations that you would like to use.

## Contributing

We welcome any contributions.
See [CONTRIBUTING.md](CONTRIBUTING.md) for more details.

## Paid assistance

You can pay us to create an improved / adapted version of this module for your own projects.
Please contact us if you like to find out more: [www.sunnysideup.co.nz](https://www.sunnysideup.co.nz).
For example, we can write tests for this module.

## Author

Sunny Side Up Ltd.

## Looking for Silverstripe Modules?

To find other modules, please visit [ssmods.com](https://ssmods.com/).
