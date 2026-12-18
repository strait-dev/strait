-- The schema before this knows no PagerDuty channel. Its deliveries go with it.
DELETE FROM notification_channels WHERE channel_type = 'pagerduty';
ALTER TABLE notification_channels
    DROP CONSTRAINT notification_channels_channel_type_check,
    ADD CONSTRAINT notification_channels_channel_type_check
        CHECK (channel_type = ANY (ARRAY['slack'::text, 'discord'::text, 'webhook'::text, 'email'::text]));
