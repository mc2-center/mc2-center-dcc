# Deprecated scripts

The CCKP pipeline does not use these scripts. They are kept for reference only. They are not maintained, and
their tests do not run (`pytest.ini` collects only `tests/`). Each file keeps its old path below `deprecated/`.

| Script | What it did | Replaced by |
|---|---|---|
| `build_ttl_graphs.sh`, `utils/csv_to_ttl.py` | Converted the data model CSV to TTL (RDF). | The kg-pipeline in the data-models repo (`kg-pipeline/`). |
| `build_ttl_templates.sh`, `utils/build_template_ttl.py` | Converted template CSVs to TTL template specifications. | The kg-pipeline in the data-models repo. |
| `utils/reporter_project_query.py`, `utils/clean_reporter_results.py` | Queried NIH RePORTER and cleaned the results. | `utils/reporter_grants.py`. |
| `utils/process_arachne_mapping.py` | Built General Commons metadata from an arachne agent mapping. | Not used. |
| `portal_tables/build_table_view.py` | Created an EntityView from a list of scope IDs. | Not used. |
| `utils/make_folders.py` | Created folders in a list of Synapse projects. | `portal_tables/create_grant_projects.py`. |
| `utils/change_entity_parent.sh` | Moved entities listed in a CSV to a new parent. | Not used (one-time task). |
| `utils/upload_files.py` | Uploaded the files of a TSV manifest. | Not used. |
| `utils/reset_teams.py` | Removed the members of a Synapse team. | Not used (one-time task). |
| `utils/get_entity_ids.py` | Got the Synapse IDs of the entities that have a given name. | Not used. |
| `utils/check_cert.py` | Checked the certification of Synapse users. | Not used. |
| `tests/test_csv_to_ttl.py`, `tests/fixtures/csv_to_ttl/` | Tests of `csv_to_ttl.py`. | Not run. |

The two shell scripts call the Python scripts at their new paths. Run them from the repo root.

Some scripts load `portal_tables/utils.py` by a path relative to their own folder. After the move, that path is
wrong. Correct it before you use such a script.
