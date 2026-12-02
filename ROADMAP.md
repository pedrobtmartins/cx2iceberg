# Roadmap

What is planned after 0.3.0. The current limitations are in the [README](README.md#limitations).

## Now

| Item | Why |
|---|---|
| Run the tests in CI | There is no CI yet. |
| Publish releases | 0.2.0 and 0.3.0 exist only in the changelog. |
| End-to-end test on real AWS | AWS is faked in the tests; the Athena path has never run against real services. |

## Next

**Writing to Iceberg**

| Item | Why |
|---|---|
| Atomic `replace_by` | A failure between the `DELETE` and the `INSERT` leaves the old rows deleted. |
| Detect partition-spec changes | The pre-check only compares column types. |
| Delete rows `merge` no longer produces | A child removed from the BOM stays in the table. |
| Process large volumes in batches | Everything is processed in memory today. |
| Propose schema changes between model versions | A new model version only makes the pre-check fail. |

**No-code: the Studio**

| Item | Why |
|---|---|
| Build every transformation in the Studio | Conditional values, composed text, partitioning and version mapping still need the YAML. |
| Load from the Studio, no command line | The Studio builds the configuration, but loading still needs the CLI. |
| Ready-made configurations | SerialPart, Batch, SingleLevelBomAsBuilt and PCF without configuration work. |

**Distribution**

| Item | Why |
|---|---|
| Publish to PyPI | Today it only installs from source. |

This roadmap is a plan, not a promise. Ideas and questions are welcome as [issues](https://github.com/pedrobtmartins/cx2iceberg/issues).
