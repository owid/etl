---
tags:
  - 👷 Staff
  - Data Workflow
  - Advanced
icon: lucide/lock
---

# Private datasets

While most of the data at OWID is publicly available, some datasets are added to our catalog with some restrictions. These include datasets that are not redistributable, or that are not meant to be shared with the public. This can happen due to a strict license by the data producer, or because the data is still in a draft stage and not ready for public consumption.

Various privacy configurations are available:

- Disable data downloading options on Grapher.
- Disable public access to the original file (snapshot).
- Hide the dataset from our public catalog (accessible via `owid-catalog`).

In the following, we explain how to create private steps in the ETL pipeline and how to run them.

## Create a private step


!!! tip "Make your dataset completely private"

    - **Snapshot**: Set `meta.is_public` to `false` in the snapshot DVC file.
    - **Meadow, Garden, Grapher**: Use `data-private://` prefix in the step name in the DAG. Set `dataset.non_redistributable` to `true` in the dataset garden metadata.

### Snapshot

To create a private snapshot step, set the `meta.is_public` property in the snapshot .dvc file to false:

```yaml
meta:
  is_public: false

  origin:
    # Data product / Snapshot
    title: World Population Prospects
    ...
```

This will prevent the file to be publicly accessible without the appropriate credentials.

### Meadow, Garden, Grapher

Creating a private data step means that the data will not be listed in the public catalog, and therefore will not be accessible via `owid-catalog`.

To create a private data step (meadow, garden or grapher) simply use `data-private` prefix in the step name in the DAG. For example, the step `grapher/ihme_gbd/2024-06-10/leading_causes_deaths` (this is from [:fontawesome-brands-github: health.yml](https://github.com/owid/etl/blob/master/dag/health.yml)) is private:

```yaml
# IHME GBD Leading cause of  deaths - update
data-private://meadow/ihme_gbd/2024-06-10/cause_hierarchy:
  - snapshot-private://ihme_gbd/2024-06-10/cause_hierarchy.csv
data-private://garden/ihme_gbd/2024-06-10/leading_causes_deaths:
  - data-private://garden/ihme_gbd/2024-05-20/gbd_cause
  - data-private://meadow/ihme_gbd/2024-06-10/cause_hierarchy
data-private://grapher/ihme_gbd/2024-06-10/leading_causes_deaths:
  - data-private://garden/ihme_gbd/2024-06-10/leading_causes_deaths
```

!!! note "Make the data non-downloadable"

    To make the data non-downloadable on Grapher, set the `non_redistributable` property in the dataset metadata (typically the garden metadata yaml file) to `true`:

    ```yaml
    dataset:
      non_redistributable: true
    ```

    A non-redistributable dataset must also be private, including its snapshot: otherwise its whole tables can still be downloaded from the catalog. A unit test checks this.

## Running private ETL

Private steps run like any other step; `etl run` includes them by default. To leave them out (for instance without access to the private bucket), pass `--public-only`, which also skips the steps downstream of them:

```
etl run [step-name] --public-only
```

## Making public data private

Set `meta.is_public` to `false` in the snapshot DVC file, re-run the snapshot step to upload the file to the private bucket (`r2:owid-snapshots-private/`), and switch the steps to `data-private://` in the DAG. The next catalog publish moves the tables to the private catalog bucket and deletes their public copies.

The old snapshot file stays publicly downloadable, and re-running the snapshot logs a warning with its URL. The public bucket (`r2:owid-snapshots/`) has a lock that rejects deletes, so ask someone with Cloudflare admin access to remove the file.

If the dataset has a public dataset page (`dataset_page: true` in its `.meta.yml`), the page is not removed for you: its CSV, Excel and parquet files stay public under `catalog.ourworldindata.org/<namespace>/<short_name>/` until you delete that folder from the catalog bucket (`r2:owid-catalog/<namespace>/<short_name>/`).

## Bringing private data to public

If you want to make a private step public simply follow the steps below:

- **In the DAG:** Replace `data-private://` prefix with `data://`.
- **In the snapshot DVC file**: Set `meta.is_public` to `true` (or simply remove this property).
- (Optional) **Allow for Grapher downloads**: Set `dataset.non_redistributable` to `false` in the dataset garden metadata (or simply remove this property).

After this, re-run the snapshot step to upload it to the public bucket (`r2:owid-snapshots/`). Without this step, the file would remain in the private bucket (`r2:owid-snapshots-private/`). Then commit your changes.
