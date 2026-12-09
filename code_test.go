package trans

import "testing"

func TestHTTPStatusMapping(t *testing.T) {
	for code, want := range map[Code]int{
		OK: 200, Canceled: 499, Unknown: 500,
		InvalidArgument: 400, DeadlineExceeded: 504, NotFound: 404,
		AlreadyExists: 409, PermissionDenied: 403, ResourceExhausted: 429,
		FailedPrecondition: 400, Aborted: 409, OutOfRange: 400,
		Unimplemented: 501, Internal: 500, Unavailable: 503,
		DataLoss: 500, Unauthenticated: 401,
	} {
		if got := code.HTTPStatus(); got != want {
			t.Errorf("httpStatus(%s) = %d, want %d", code, got, want)
		}
	}
}

func TestCodeString(t *testing.T) {
	want := []string{
		"OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED",
		"NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED",
		"FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED",
		"INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED", "UNKNOWN",
	}
	for i, name := range want {
		if got := Code(i).String(); got != name {
			t.Errorf("Code(%d).String() = %q, want %q", i, got, name)
		}
	}
	if Code(99).HTTPStatus() != 500 {
		t.Error("unknown code must map to 500")
	}
}
