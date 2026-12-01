CREATE TABLE "job_message_outbox" (
 "id" UUID PRIMARY KEY, "deduplication_key" TEXT NOT NULL UNIQUE, "routing_key" TEXT NOT NULL,
 "source_job_id" UUID NOT NULL, "generation" TEXT NOT NULL, "body" JSONB NOT NULL, "created_at" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
 "published_at" TIMESTAMP(3), "attempts" INTEGER NOT NULL DEFAULT 0, "last_error" TEXT,
 "next_attempt_at" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
 "claim_token" UUID, "claim_expires_at" TIMESTAMP(3)
);
CREATE INDEX "job_message_outbox_published_at_next_attempt_at_idx" ON "job_message_outbox" ("published_at", "next_attempt_at");
CREATE INDEX "job_message_outbox_source_job_id_generation_idx" ON "job_message_outbox" ("source_job_id", "generation");
