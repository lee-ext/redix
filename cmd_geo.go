package redix

import (
	"context"
	"slices"
)

// GeoPosRes decodes optional [longitude, latitude] coordinates from GEOPOS.
type GeoPosRes struct{ _CmdReply }

// MGetGeoPos decodes each member's coordinates and presence flag.
func (r GeoPosRes) MGetGeoPos() ([]GeoPos, []bool, error) {
	return r.base.MGetGeoPos()
}

// GeoSearchRes decodes member names and optional distance, hash, and coordinates.
type GeoSearchRes struct{ _CmdReply }

func (r GeoSearchRes) MGet[T RedisType]() ([]T, []bool, error) { return r.base.MGet[T]() }

func (r GeoSearchRes) MGetT2[R0, R1 RedisType]() ([]T2[R0, R1], [][2]bool, error) {
	return r.base.MGetT2[R0, R1]()
}

// GetMap decodes member-value pairs produced by one WITH option.
func (r GeoSearchRes) GetMap[K interface {
	comparable
	RedisType
}, V RedisType]() (map[K]V, error) {
	return r.base.GetMap[K, V]()
}

func (r GeoSearchRes) MGetT3[R0, R1, R2 RedisType]() ([]T3[R0, R1, R2], [][3]bool, error) {
	return r.base.MGetT3[R0, R1, R2]()
}

func (r GeoSearchRes) MGetT4[R0, R1, R2, R3 RedisType]() ([]T4[R0, R1, R2, R3], [][4]bool, error) {
	return r.base.MGetT4[R0, R1, R2, R3]()
}

// Geospatial.

// CmdGeoAdd prepares GEOADD. Option methods return a copy of the command.
type CmdGeoAdd struct{ _KeyOptCmd }

func (CmdAPI) GeoAdd(key string, entries ...any) CmdGeoAdd {
	return CmdGeoAdd{newKeyOptCmd("GEOADD", concatArgs([]any{key}, entries))}
}

// NX adds new members only.
func (c CmdGeoAdd) NX() CmdGeoAdd { return CmdGeoAdd{c.withOpt("NX")} }

// XX updates existing members only.
func (c CmdGeoAdd) XX() CmdGeoAdd { return CmdGeoAdd{c.withOpt("XX")} }

// CH counts updated members as well as new members.
func (c CmdGeoAdd) CH() CmdGeoAdd { return CmdGeoAdd{c.withOpt("CH")} }

// CmdGeoPos prepares GEOPOS.
type CmdGeoPos struct{ _AnyCmd[GeoPosRes] }

func (CmdAPI) GeoPos(key string, members ...any) CmdGeoPos {
	return CmdGeoPos{newAnyCmd[GeoPosRes]("GEOPOS", concatArgs([]any{key}, members)...)}
}

// CmdGeoDist prepares GEODIST.
type CmdGeoDist struct{ _MixedCmd[OneRes] }

func (CmdAPI) GeoDist(key string, first, second any, unit ...string) CmdGeoDist {
	q := _MixedArgs{
		cmd: "GEODIST", key: key, flags: _CmdKey,
		args: []any{first, second}, words: slices.Clone(unit),
	}
	return CmdGeoDist{_MixedCmd[OneRes]{args: q}}
}

// CmdGeoHash prepares GEOHASH.
type CmdGeoHash struct{ _AnyCmd[MGetRes] }

func (CmdAPI) GeoHash(key string, members ...any) CmdGeoHash {
	return CmdGeoHash{newAnyCmd[MGetRes]("GEOHASH", concatArgs([]any{key}, members)...)}
}

// CmdGeoSearch prepares GEOSEARCH.
type CmdGeoSearch struct {
	key     string
	options []any
}

func (CmdAPI) GeoSearch(key string, options ...any) CmdGeoSearch {
	return CmdGeoSearch{key: key, options: slices.Clone(options)}
}

func (c CmdGeoSearch) rawCmd() _Command {
	return _Command{cmd: "GEOSEARCH", args: concatArgs([]any{c.key}, c.options)}
}

func (c CmdGeoSearch) Exec(ex Executor) GeoSearchRes {
	return GeoSearchRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdGeoSearch) ExecWithCtx(ctx context.Context, ex Executor) GeoSearchRes {
	return GeoSearchRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

func (c CmdGeoSearch) Send(conn Conn) error {
	return c.rawCmd().Send(conn)
}

// WithDist includes the distance from the search center.
func (c CmdGeoSearch) WithDist() CmdGeoSearch {
	c.options = slices.Concat(c.options, []any{"WITHDIST"})
	return c
}

// WithHash includes the raw geohash score.
func (c CmdGeoSearch) WithHash() CmdGeoSearch {
	c.options = slices.Concat(c.options, []any{"WITHHASH"})
	return c
}

// WithCoord includes the longitude and latitude.
func (c CmdGeoSearch) WithCoord() CmdGeoSearch {
	c.options = slices.Concat(c.options, []any{"WITHCOORD"})
	return c
}

// CmdGeoSearchStore prepares GEOSEARCHSTORE.
type CmdGeoSearchStore struct{ _AnyCmd[OneRes] }

func (CmdAPI) GeoSearchStore(destination, source string, options ...any) CmdGeoSearchStore {
	return CmdGeoSearchStore{newAnyCmd[OneRes]("GEOSEARCHSTORE", concatArgs([]any{destination, source}, options)...)}
}
