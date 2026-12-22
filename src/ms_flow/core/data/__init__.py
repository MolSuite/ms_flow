"""How the data of a project is kept: containers, their catalog, and what reads and writes them.

Nothing is imported here: `shard` has no dependency, and a worker that only reads one must not
pay for the database.
"""
