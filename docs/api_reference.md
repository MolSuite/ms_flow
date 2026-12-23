# API reference

The reference below is generated from the Python sources. Names beginning
with an underscore are implementation details.

## Workspace

::: ms_flow.main.Workspace
    options:
      inherited_members: true
      show_if_no_docstring: true

## Tasks and jobs

::: ms_flow.engine
    options:
      members:
        - task
        - job
        - chain
        - cleanup
        - report
        - launched
        - content_key
        - writer
        - JobSnapshot
        - TaskSnapshot

## Sinks

::: ms_flow.sinks

## Queries

::: ms_flow.query

## The engine

::: ms_flow.engine
    options:
      members:
        - Engine
        - ProcessExecutor
        - ThreadExecutor
        - RayExecutor
        - read_metrics
        - Flow

## Hosts and executors

::: ms_flow.core.settings.models.HostConfig

::: ms_flow.core.settings.models.ExecutorConfig

## Tables

::: ms_flow.core.data.keyed.Table

::: ms_flow.table

## Storage

::: ms_flow.strata
    options:
      members:
        - IdSet
        - configure_project
        - allocate
        - reserve
        - write_entity_set
        - add_to_entity_set
        - remove_from_entity_set
        - read_entity_set
        - read_entity_set_bits
        - list_entity_sets
        - delete_entity_set
        - exclude
        - restore
        - active_exclusions
        - Relation
        - declare_relations
        - cascade_delete
        - orphans
        - tidy_tables
        - container_usage
        - seal_open_segments
        - compare_protocols

## Payloads

::: ms_flow.payloads
    options:
      members:
        - Payload
        - PayloadStore

## Libraries

::: ms_flow.library

## Campaigns

::: ms_flow.campaign
