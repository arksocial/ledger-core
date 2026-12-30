DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM command_outbox AS outbox
        JOIN command_receipts AS receipts ON receipts.command_id = outbox.command_id
        WHERE receipts.status IN ('succeeded', 'failed_permanent')
          AND (
              receipts.payload_hash <> outbox.payload_hash
              OR receipts.command_type <> outbox.command_type
          )
    ) THEN
        RAISE EXCEPTION 'cannot validate command sequencing with mismatched command receipts';
    END IF;
END $$;
