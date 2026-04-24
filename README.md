## About this product

Please explain what this product does. Please explain the scope and also explain the limitations.

## Data Input Scope

Example inputs,:

Read
ods.<some_schema>.<some_table>

## Outcome datasets

Example: gadp_cdm.<some_schema>.<some_table> 


## Data Schema

Example schema, please edit:

|       **Name**      | **Data type** | **Unit** |                                        **Description**                                       |  **Potential PII**  | 
|:-------------------:|:-------------:|:--------:|:--------------------------------------------------------------------------------------------:|:-------------------:|
|    FIRST COLUMN     |     string    |          | Description of col1                                                                          |         Yes         |
|    SECOND COLUMN    |     string    |          | Description of col2                                                                          |          No         |

## Key contacts

1) ODS: John Doe
2) CDM: James Kelley  

## Data Arrival guarantee

1) Job Refresh schedule: daily
2) Data arrival guarantee: None, we have late arriving data. 90% events arrive in 72 hours.

## Current Limitations
This dataset is currently only partially populated for 70% of PCDOV brands

## Contributing

All contributions, bug reports, bug fixes, documentation improvements, enhancements, and ideas are welcome.

### Clone the repository

First, clone the repository onto your local environment.
```shell
git clone <git url>
```

### Create a feature branch

Then, create a feature branch for making your changes.
```shell
git checkout -b dev-new-feature
```

Commit your changes and push your local branch to the remote repository.
```shell
git push -u origin dev-new-feature
```

### Create a Pull Request

Once you have completed your developments and wish to integrate them to the `dev`
branch, create a pull request on GitHub. Then assign the pull request review
to one of the owners of the repository.

A pull request will be considered for merging when you have an all 'green' build.
If any tests are failing, then you will get a red 'X', where you can click through
to see the individual failed tests. You can see below an example of a green build.

### Git commit message guidelines

The purpose of a git commit message is to summarize what you changed and why.
Committing regularly allows the other users to easily follow the development of
the code and to rework on it. To allow a good understanding of the commit
messages, please use the following structure:
```
<type of change> <scope>: <description of the change>
```
where `<type of change>` can be taken from the table below (adapted from
numpy developer guide). The last column corresponds to the legacy acronym
system,

| <type of change> | Description                                        | Legacy acronyms |
| ---------------- | -------------------------------------------------- | --------------- |
| API              | an (incompatible) API change                       |                 |
| BENCH            | changes to the benchmark suite                     |                 |
| BLD              | change related to building/CI                      |                 |
| FIX              | bug fix                                            | fix             |
| DEP              | deprecate something, or remove a deprecated object |                 |
| DOC              | documentation                                      | doc             |
| ENH              | enhancement                                        | feat            |
| MAINT (or MNT)   | maintenance commit (refactoring, typos, etc.)      | refactor, minor |
| REV              | revert an earlier commit                           |                 |
| STY              | style fix (whitespace, PEP8)                       | style           |
| TST              | addition or modification of tests                  | test            |
| REL              | related to releasing                               |                 |
| NBK              | addition or modification of notebooks              | notebook        |


- `<scope>`: name of the sub-package of the python package containing the file(s) concerned by the commit.

- `<description of the change>`: brief description of the change. Use the
present tense (e.g. "Change", not "Changed" / "Changes"), don't add any dot (.)
at the end of the description.

# Project Title

This is a sample project to test pre-commit hooks.

## Features

- JSON syntax validation
- YAML syntax validation
- Markdown linting
- Python code formatting and linting
- SQL syntax validation
