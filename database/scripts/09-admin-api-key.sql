INSERT INTO api_keys (key_hash, permission)
VALUES (
    encode(sha256(convert_to('admin_test_key', 'UTF8')), 'hex'),
    'admin'
)
ON CONFLICT (key_hash) DO UPDATE
SET permission = EXCLUDED.permission;
