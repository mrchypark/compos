# Graph application boundary

Knowledge is owned externally. Its dedicated Concept graph projection, traversal,
reachability and grounding APIs have been removed from Compos. Generic object
relations and Ontology specs remain SQL-backed. Rhiza continues to provide the
embedded storage runtime; no application graph worker is started. Persisted graph
artifacts are left untouched. Rhiza v0.41.0 managed Graph property indexes are
optional and require a managed Graph profile; Compos does not configure or manage
them, and indexed-recovery safeguards apply only to that profile.
