-- A pending delivery of a subscription goes to the address the subscription has when it is sent. A
-- pending row that is given another address is looked at again, as a row that is put back is: it waits
-- when nobody approved the new address. A pending row that keeps its address is not looked at: that
-- address was approved when the row was queued.
CREATE OR REPLACE TRIGGER webhook_deliveries_await_approval_again BEFORE UPDATE ON webhook_deliveries
    FOR EACH ROW WHEN (NEW.status = 'pending' AND (OLD.status <> 'pending' OR NEW.webhook_url IS DISTINCT FROM OLD.webhook_url))
    EXECUTE FUNCTION webhook_delivery_await_approval();
