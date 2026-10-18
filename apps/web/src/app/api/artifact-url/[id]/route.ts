import { ApiError } from '@metamorph/api-client';
import { NextResponse } from 'next/server';
import { api } from '@/lib/api';

export async function GET(
  _req: Request,
  { params }: { params: Promise<{ id: string }> },
) {
  const { id } = await params;
  try {
    const { url } = await api.getArtifactUrl(id);
    return NextResponse.redirect(url);
  } catch (error) {
    const status = error instanceof ApiError && error.status === 404 ? 404 : 502;
    return NextResponse.json({ error: status === 404 ? 'Not found' : 'Artifact service unavailable' }, { status });
  }
}
