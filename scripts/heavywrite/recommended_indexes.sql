-- Recommended explicit composite covering keys for hot REALHEAVYWRITETEST read
-- families. These are ordinary derived fixed-width B+tree sidecars (no row-format
-- change); planner covering scans can answer projected/aggregated columns from
-- these keys without reading .fdb row slots.
ALTER TABLE messages
  ADD KEY idx_hw_messages_conv_status_created (conversation_id, status, created_at, sender_id);
ALTER TABLE notifications
  ADD KEY idx_hw_notif_user_read_created (user_id, read_at, created_at, kind);
ALTER TABLE posts
  ADD KEY idx_hw_posts_status_created_user (status, created_at, user_id, like_count);
ALTER TABLE comments
  ADD KEY idx_hw_comments_post_status_created (post_id, status, created_at, user_id);
