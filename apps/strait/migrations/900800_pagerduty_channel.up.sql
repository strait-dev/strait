-- PagerDuty is a fifth kind of notification channel. The new check is added NOT VALID and validated by 900801.
ALTER TABLE notification_channels
    DROP CONSTRAINT notification_channels_channel_type_check,
    ADD CONSTRAINT notification_channels_channel_type_check
        CHECK (channel_type = ANY (ARRAY['slack'::text, 'discord'::text, 'webhook'::text, 'email'::text, 'pagerduty'::text])) NOT VALID;
