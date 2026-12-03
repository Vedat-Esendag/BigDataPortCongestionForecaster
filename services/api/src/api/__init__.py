"""Stateless web tier for the port visits analysis. It keeps no data of its own.

The visits come from the store VISITS_SOURCE picks (api.stores): the Cassandra visits tables
(cassandra, as on Kubernetes) or the sample file shipped in the package (fixture, the default, for
tests and compose). The port list comes from config/ports.yaml.
"""
