package redix

import (
	"context"
	"slices"
)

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
type CmdGeoPos struct{ _AnyCmd[MGetRes] }

func (CmdAPI) GeoPos(key string, members ...any) CmdGeoPos {
	return CmdGeoPos{newAnyCmd[MGetRes]("GEOPOS", concatArgs([]any{key}, members)...)}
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

type _GeoSearchOpts struct {
	fromKind   uint8 // 1=member, 2=lonlat
	member     string
	lon, lat   float64
	byKind     uint8 // 1=radius, 2=box
	dim1, dim2 float64
	unit       string
	order      string
	count      int64
	hasCount   bool
	countAny   bool
}

func (o _GeoSearchOpts) appendTo(args []any) []any {
	switch o.fromKind {
	case 1:
		args = append(args, "FROMMEMBER", o.member)
	case 2:
		args = append(args, "FROMLONLAT", o.lon, o.lat)
	}
	switch o.byKind {
	case 1:
		args = append(args, "BYRADIUS", o.dim1, o.unit)
	case 2:
		args = append(args, "BYBOX", o.dim1, o.dim2, o.unit)
	}
	if o.order != "" {
		args = append(args, o.order)
	}
	if o.hasCount {
		args = append(args, "COUNT", o.count)
		if o.countAny {
			args = append(args, "ANY")
		}
	}
	return args
}

// CmdGeoSearch prepares GEOSEARCH. Each option returns a copy.
type CmdGeoSearch struct {
	key       string
	opts      _GeoSearchOpts
	withCoord bool
	withDist  bool
	withHash  bool
}

func (CmdAPI) GeoSearch(key string) CmdGeoSearch {
	return CmdGeoSearch{key: key}
}

func (c CmdGeoSearch) FromMember(member string) CmdGeoSearch {
	c.opts.fromKind, c.opts.member = 1, member
	return c
}

func (c CmdGeoSearch) FromLonLat(lon, lat float64) CmdGeoSearch {
	c.opts.fromKind, c.opts.lon, c.opts.lat = 2, lon, lat
	return c
}

func (c CmdGeoSearch) ByRadius(radius float64, unit string) CmdGeoSearch {
	c.opts.byKind, c.opts.dim1, c.opts.unit = 1, radius, unit
	return c
}

func (c CmdGeoSearch) ByBox(width, height float64, unit string) CmdGeoSearch {
	c.opts.byKind, c.opts.dim1, c.opts.dim2, c.opts.unit = 2, width, height, unit
	return c
}

func (c CmdGeoSearch) Asc() CmdGeoSearch {
	c.opts.order = "ASC"
	return c
}

func (c CmdGeoSearch) Desc() CmdGeoSearch {
	c.opts.order = "DESC"
	return c
}

func (c CmdGeoSearch) Count(count int64) CmdGeoSearch {
	c.opts.count, c.opts.hasCount, c.opts.countAny = count, true, false
	return c
}

func (c CmdGeoSearch) CountAny(count int64) CmdGeoSearch {
	c.opts.count, c.opts.hasCount, c.opts.countAny = count, true, true
	return c
}

// WithCoord includes the longitude and latitude.
func (c CmdGeoSearch) WithCoord() CmdGeoSearch {
	c.withCoord = true
	return c
}

// WithDist includes the distance from the search center.
func (c CmdGeoSearch) WithDist() CmdGeoSearch {
	c.withDist = true
	return c
}

// WithHash includes the raw geohash score.
func (c CmdGeoSearch) WithHash() CmdGeoSearch {
	c.withHash = true
	return c
}

func (c CmdGeoSearch) rawCmd() _Command {
	args := c.opts.appendTo(make([]any, 0, 14))
	if c.withCoord {
		args = append(args, "WITHCOORD")
	}
	if c.withDist {
		args = append(args, "WITHDIST")
	}
	if c.withHash {
		args = append(args, "WITHHASH")
	}
	return _Command{cmd: "GEOSEARCH", key: c.key, flags: _CmdKey, args: args}
}

func (c CmdGeoSearch) Exec(ex Executor) GeoSearchRes {
	return GeoSearchRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdGeoSearch) ExecWithCtx(ctx context.Context, ex Executor) GeoSearchRes {
	return GeoSearchRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}

// CmdGeoSearchStore prepares GEOSEARCHSTORE. Each option returns a copy.
type CmdGeoSearchStore struct {
	destination string
	source      string
	opts        _GeoSearchOpts
	storeDist   bool
}

func (CmdAPI) GeoSearchStore(destination, source string) CmdGeoSearchStore {
	return CmdGeoSearchStore{destination: destination, source: source}
}

func (c CmdGeoSearchStore) FromMember(member string) CmdGeoSearchStore {
	c.opts.fromKind, c.opts.member = 1, member
	return c
}

func (c CmdGeoSearchStore) FromLonLat(lon, lat float64) CmdGeoSearchStore {
	c.opts.fromKind, c.opts.lon, c.opts.lat = 2, lon, lat
	return c
}

func (c CmdGeoSearchStore) ByRadius(radius float64, unit string) CmdGeoSearchStore {
	c.opts.byKind, c.opts.dim1, c.opts.unit = 1, radius, unit
	return c
}

func (c CmdGeoSearchStore) ByBox(width, height float64, unit string) CmdGeoSearchStore {
	c.opts.byKind, c.opts.dim1, c.opts.dim2, c.opts.unit = 2, width, height, unit
	return c
}

func (c CmdGeoSearchStore) Asc() CmdGeoSearchStore {
	c.opts.order = "ASC"
	return c
}

func (c CmdGeoSearchStore) Desc() CmdGeoSearchStore {
	c.opts.order = "DESC"
	return c
}

func (c CmdGeoSearchStore) Count(count int64) CmdGeoSearchStore {
	c.opts.count, c.opts.hasCount, c.opts.countAny = count, true, false
	return c
}

func (c CmdGeoSearchStore) CountAny(count int64) CmdGeoSearchStore {
	c.opts.count, c.opts.hasCount, c.opts.countAny = count, true, true
	return c
}

// StoreDist stores items with their distance from the center as sorted set scores.
func (c CmdGeoSearchStore) StoreDist() CmdGeoSearchStore {
	c.storeDist = true
	return c
}

func (c CmdGeoSearchStore) rawCmd() _Command {
	args := make([]any, 2, 14)
	args[0], args[1] = c.destination, c.source
	args = c.opts.appendTo(args)
	if c.storeDist {
		args = append(args, "STOREDIST")
	}
	return rawCommand("GEOSEARCHSTORE", args...)
}

func (c CmdGeoSearchStore) Exec(ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(baseCtx(), ex)}}
}

func (c CmdGeoSearchStore) ExecWithCtx(ctx context.Context, ex Executor) OneRes {
	return OneRes{_CmdReply{base: c.rawCmd().exec(ctx, ex)}}
}
