-- Name who flipped is_active. The old default label is not written anymore.
-- source is one of discovery_rank, cull_hold, harvest_insert, manual.
-- reason is the short why. An open cull hold wins over the promote setting.
-- Does not change which wallets promote turns on, and does not flip is_active.
-- Rollback: 20261204151000_active_audit_reason.down.sql

ALTER TABLE wallet_ops.tracked_wallet_active_audit
  ADD COLUMN IF NOT EXISTS reason text;

UPDATE wallet_ops.tracked_wallet_active_audit
SET reason = COALESCE(NULLIF(btrim(reason), ''), 'legacy ' || source),
    source = CASE
      WHEN source IN ('discovery_rank', 'cull_hold', 'harvest_insert', 'manual') THEN source
      ELSE 'manual'
    END
WHERE reason IS NULL
   OR btrim(reason) = ''
   OR source IS NULL
   OR source NOT IN ('discovery_rank', 'cull_hold', 'harvest_insert', 'manual');

ALTER TABLE wallet_ops.tracked_wallet_active_audit
  ALTER COLUMN reason SET NOT NULL;

ALTER TABLE wallet_ops.tracked_wallet_active_audit
  DROP CONSTRAINT IF EXISTS tracked_wallet_active_audit_source_chk;

ALTER TABLE wallet_ops.tracked_wallet_active_audit
  ADD CONSTRAINT tracked_wallet_active_audit_source_chk
  CHECK (source IN ('discovery_rank', 'cull_hold', 'harvest_insert', 'manual'));

COMMENT ON TABLE wallet_ops.tracked_wallet_active_audit IS
  'One row each time public.tracked_wallets.is_active changes. source is discovery_rank, cull_hold, harvest_insert, or manual.';

CREATE OR REPLACE FUNCTION wallet_ops.log_tracked_wallet_active()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = wallet_ops, pg_catalog
AS $fn$
DECLARE
  v_source text;
  v_reason text;
BEGIN
  v_source := NULLIF(btrim(current_setting('wallet_ops.is_active_source', true)), '');
  IF TG_OP = 'UPDATE' AND NEW.is_active IS NOT DISTINCT FROM OLD.is_active THEN
    RETURN NEW;
  END IF;
  IF TG_OP = 'INSERT' AND NEW.is_active IS NOT TRUE AND v_source IS DISTINCT FROM 'harvest_insert' THEN
    RETURN NEW;
  END IF;
  IF NEW.is_active IS NOT TRUE
     AND to_regclass('wallet_ops.tracked_wallet_cull_hold') IS NOT NULL
     AND EXISTS (
       SELECT 1 FROM wallet_ops.tracked_wallet_cull_hold h
       WHERE h.wallet_address = NEW.wallet_address
         AND h.released_at IS NULL
     ) THEN
    v_source := 'cull_hold';
    v_reason := 'open cull hold';
  ELSIF v_source = 'discovery_rank' THEN
    v_reason := '30-day promote';
  ELSIF v_source = 'harvest_insert' THEN
    v_reason := 'tracker harvest';
  ELSIF v_source = 'cull_hold' THEN
    v_reason := 'open cull hold';
  ELSIF v_source = 'manual' THEN
    v_reason := 'unattributed write';
  ELSIF TG_OP = 'INSERT' AND NEW.source = 'tracker_traders' THEN
    v_source := 'harvest_insert';
    v_reason := 'tracker harvest';
  ELSE
    v_source := 'manual';
    v_reason := 'unattributed write';
  END IF;
  INSERT INTO wallet_ops.tracked_wallet_active_audit (
    wallet_address, old_active, new_active, source, reason
  ) VALUES (
    NEW.wallet_address,
    CASE WHEN TG_OP = 'UPDATE' THEN OLD.is_active ELSE NULL END,
    NEW.is_active,
    v_source,
    v_reason
  );
  RETURN NEW;
END
$fn$;

REVOKE ALL ON FUNCTION wallet_ops.log_tracked_wallet_active() FROM PUBLIC, anon, authenticated;
