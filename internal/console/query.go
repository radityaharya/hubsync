package console

import (
	"fmt"
	"net/url"
	"strconv"

	"hubsync/internal/console/dto"
)

const (
	defaultSpokeLimit    = 50
	maxSpokeLimit        = 500
	defaultConflictLimit = 50
	maxConflictLimit     = 200
)

func parseRange(raw string) (dto.Range, error) {
	if raw == "" {
		return dto.Range24h, nil
	}
	r := dto.Range(raw)
	switch r {
	case dto.Range1h, dto.Range6h, dto.Range24h, dto.Range7d:
		return r, nil
	default:
		return "", &badRequestError{msg: "invalid range"}
	}
}

func parseIntParam(raw, name string) (int, bool, error) {
	if raw == "" {
		return 0, false, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false, &badRequestError{msg: fmt.Sprintf("invalid %s", name)}
	}
	return n, true, nil
}

func clampLimit(n, max int) int {
	if n < 1 {
		return 1
	}
	if n > max {
		return max
	}
	return n
}

func parseSpokeQuery(q url.Values) (dto.SpokeQuery, error) {
	out := dto.SpokeQuery{Limit: defaultSpokeLimit}
	filter := q.Get("filter")
	if filter == "" {
		filter = "all"
	}
	switch filter {
	case "all", "failing", "behind", "disconnected", "old_agent":
		out.Filter = filter
	default:
		return dto.SpokeQuery{}, &badRequestError{msg: "invalid filter"}
	}
	out.Search = q.Get("q")
	out.Zone = q.Get("zone")
	if n, present, err := parseIntParam(q.Get("limit"), "limit"); err != nil {
		return dto.SpokeQuery{}, err
	} else if present {
		out.Limit = clampLimit(n, maxSpokeLimit)
	}
	if n, present, err := parseIntParam(q.Get("offset"), "offset"); err != nil {
		return dto.SpokeQuery{}, err
	} else if present {
		if n < 0 {
			n = 0
		}
		out.Offset = n
	}
	return out, nil
}

func parseConflictQuery(q url.Values) (dto.ConflictQuery, error) {
	out := dto.ConflictQuery{Limit: defaultConflictLimit, Range: dto.Range24h}
	out.Table = q.Get("table")
	out.Origin = q.Get("origin")
	if n, present, err := parseIntParam(q.Get("limit"), "limit"); err != nil {
		return dto.ConflictQuery{}, err
	} else if present {
		out.Limit = clampLimit(n, maxConflictLimit)
	}
	if raw := q.Get("before"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return dto.ConflictQuery{}, &badRequestError{msg: "invalid before"}
		}
		if n < 0 {
			n = 0
		}
		out.Before = n
	}
	rng, err := parseRange(q.Get("range"))
	if err != nil {
		return dto.ConflictQuery{}, err
	}
	out.Range = rng
	return out, nil
}

func parseConfirmParam(raw string) (bool, error) {
	if raw == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, &badRequestError{msg: "invalid confirm"}
	}
	return v, nil
}
