-- One write cycle of one agent: read the artifact's version, commit off it.
-- A refused cycle reads again on its next turn. Run by tools/run_pg_commit_budget.py.
SELECT version AS v FROM :schema.artifacts WHERE tenant_id = 'budget' AND artifact_id = :artifact::text \gset
SELECT outcome FROM :schema.commit_cas('budget', :artifact::text, 'agent-' || :client_id, :v, 'h', gen_random_uuid()::text, NULL, NULL, false);
