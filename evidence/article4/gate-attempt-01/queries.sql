-- PostgreSQL oracle, after terminal commit
SELECT id, status, amount_cents, md5(items) FROM public.orders ORDER BY id;

-- PostgreSQL transaction 1, terminal
BEGIN;
UPDATE public.orders SET status='delivered' WHERE id=1;
SELECT pg_current_xact_id()::text;
COMMIT;
