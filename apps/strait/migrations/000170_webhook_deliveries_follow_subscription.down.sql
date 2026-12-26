CREATE OR REPLACE TRIGGER webhook_deliveries_await_approval_again BEFORE UPDATE ON webhook_deliveries
    FOR EACH ROW WHEN (OLD.status <> 'pending' AND NEW.status = 'pending')
    EXECUTE FUNCTION webhook_delivery_await_approval();
