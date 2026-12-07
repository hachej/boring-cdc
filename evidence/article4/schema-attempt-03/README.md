# Live schema changes

Run result: **pass**.

- nullable: capture stopped. Code `M2_RELATION_SCHEMA_CHANGE_UNSUPPORTED`. Operator step: Stop capture and retain the old source and journal. Confirm a reseed into a new empty PostgreSQL database with the configured table definition, a new empty state directory and a new slot..
- incompatible: capture stopped. Code `M2_RELATION_SCHEMA_CHANGE_UNSUPPORTED`. Operator step: Stop capture and retain the old source and journal. Confirm a reseed into a new empty PostgreSQL database with the configured table definition, a new empty state directory and a new slot..

Both status calls exited with code 4. The journal and bounded source feedback establish the capture behavior for this attempt.
