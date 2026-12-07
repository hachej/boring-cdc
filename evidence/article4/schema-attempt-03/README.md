# Live schema changes

Run result **pass**.

- Adding a nullable column. Capture stopped with `M2_RELATION_SCHEMA_CHANGE_UNSUPPORTED`.
- Changing the column type. Capture stopped with `M2_RELATION_SCHEMA_CHANGE_UNSUPPORTED`.

Stop capture and retain the old source and journal. Confirm a reseed into a new empty PostgreSQL database with the configured table definition, a new empty state directory and a new slot.
