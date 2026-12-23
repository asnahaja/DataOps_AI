import { NextResponse } from "next/server";

export async function GET() {
  try {
    const apiUrl =
      process.env.DATAOPS_API_URL ??
      "http://localhost:8000/api/v1/incidents";

    const response = await fetch(apiUrl, {
      cache: "no-store",
    });

    if (!response.ok) {
      return NextResponse.json(
        { error: "FastAPI request failed" },
        { status: response.status }
      );
    }

    const incidents = await response.json();
    return NextResponse.json(incidents);
  } catch {
    return NextResponse.json(
      { error: "Unable to connect to the DataOps AI API" },
      { status: 503 }
    );
  }
}
