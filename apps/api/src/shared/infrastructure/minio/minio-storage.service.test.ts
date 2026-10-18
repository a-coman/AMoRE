import assert from 'node:assert/strict';
import { it } from 'node:test';
import { S3Client, GetObjectCommand } from '@aws-sdk/client-s3';
import { getSignedUrl } from '@aws-sdk/s3-request-presigner';
import { MinioStorageService } from './minio-storage.service.js';

it('signs artifact URLs against the public host', async () => {
  const values = {
    MINIO_ENDPOINT: 'http://minio:9000',
    MINIO_PUBLIC_ENDPOINT: 'http://public.example:9000',
    MINIO_ACCESS_KEY: 'test-key',
    MINIO_SECRET_KEY: 'test-secret',
    MINIO_REGION: 'us-east-1',
    MINIO_BUCKET: 'test-bucket',
  };
  const previous = Object.fromEntries(
    Object.keys(values).map((key) => [key, process.env[key]]),
  );
  Object.assign(process.env, values);
  const client = new S3Client({
    endpoint: values.MINIO_PUBLIC_ENDPOINT,
    region: values.MINIO_REGION,
    forcePathStyle: true,
    credentials: {
      accessKeyId: values.MINIO_ACCESS_KEY,
      secretAccessKey: values.MINIO_SECRET_KEY,
    },
  });
  try {
    const result = await new MinioStorageService().getPresignedUrl('trace.zip');
    const url = new URL(result.url);
    const date = url.searchParams.get('X-Amz-Date')!;
    const signingDate = new Date(
      `${date.slice(0, 4)}-${date.slice(4, 6)}-${date.slice(6, 8)}T${date.slice(9, 11)}:${date.slice(11, 13)}:${date.slice(13, 15)}Z`,
    );
    const sign = getSignedUrl as unknown as (
      client: S3Client,
      command: GetObjectCommand,
      options: { expiresIn: number; signingDate: Date },
    ) => Promise<string>;
    const expected = await sign(
      client,
      new GetObjectCommand({
        Bucket: values.MINIO_BUCKET,
        Key: 'trace.zip',
      }),
      { expiresIn: 900, signingDate },
    );
    assert.equal(result.url, expected);
  } finally {
    client.destroy();
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
});
