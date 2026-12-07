-- Nullable-column case (fresh capture state)
ALTER TABLE public.orders ADD COLUMN note text NULL;

-- Incompatible-type case (fresh capture state)
ALTER TABLE public.orders ALTER COLUMN total TYPE text USING total::text;
