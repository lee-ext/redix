package redix

import "fmt"

type T2[E0, E1 any] struct {
	V0 E0
	V1 E1
}

type T3[E0, E1, E2 any] struct {
	V0 E0
	V1 E1
	V2 E2
}

type T4[E0, E1, E2, E3 any] struct {
	V0 E0
	V1 E1
	V2 E2
	V3 E3
}

type T5[E0, E1, E2, E3, E4 any] struct {
	V0 E0
	V1 E1
	V2 E2
	V3 E3
	V4 E4
}

type T6[E0, E1, E2, E3, E4, E5 any] struct {
	V0 E0
	V1 E1
	V2 E2
	V3 E3
	V4 E4
	V5 E5
}

type T7[E0, E1, E2, E3, E4, E5, E6 any] struct {
	V0 E0
	V1 E1
	V2 E2
	V3 E3
	V4 E4
	V5 E5
	V6 E6
}

type T8[E0, E1, E2, E3, E4, E5, E6, E7 any] struct {
	V0 E0
	V1 E1
	V2 E2
	V3 E3
	V4 E4
	V5 E5
	V6 E6
	V7 E7
}

func (t T2[E0, E1]) D() (E0, E1) {
	return t.V0, t.V1
}

func (t T3[E0, E1, E2]) D() (E0, E1, E2) {
	return t.V0, t.V1, t.V2
}

func (t T4[E0, E1, E2, E3]) D() (E0, E1, E2, E3) {
	return t.V0, t.V1, t.V2, t.V3
}

func (t T5[E0, E1, E2, E3, E4]) D() (E0, E1, E2, E3, E4) {
	return t.V0, t.V1, t.V2, t.V3, t.V4
}

func (t T6[E0, E1, E2, E3, E4, E5]) D() (E0, E1, E2, E3, E4, E5) {
	return t.V0, t.V1, t.V2, t.V3, t.V4, t.V5
}

func (t T7[E0, E1, E2, E3, E4, E5, E6]) D() (E0, E1, E2, E3, E4, E5, E6) {
	return t.V0, t.V1, t.V2, t.V3, t.V4, t.V5, t.V6
}

func (t T8[E0, E1, E2, E3, E4, E5, E6, E7]) D() (E0, E1, E2, E3, E4, E5, E6, E7) {
	return t.V0, t.V1, t.V2, t.V3, t.V4, t.V5, t.V6, t.V7
}

func (t T2[E0, E1]) String() string {
	return fmt.Sprintf("(%v,%v)", t.V0, t.V1)
}

func (t T3[E0, E1, E2]) String() string {
	return fmt.Sprintf("(%v,%v,%v)", t.V0, t.V1, t.V2)
}

func (t T4[E0, E1, E2, E3]) String() string {
	return fmt.Sprintf("(%v,%v,%v,%v)", t.V0, t.V1, t.V2, t.V3)
}

func (t T5[E0, E1, E2, E3, E4]) String() string {
	return fmt.Sprintf("(%v,%v,%v,%v,%v)", t.V0, t.V1, t.V2, t.V3, t.V4)
}

func (t T6[E0, E1, E2, E3, E4, E5]) String() string {
	return fmt.Sprintf("(%v,%v,%v,%v,%v,%v)", t.V0, t.V1, t.V2, t.V3, t.V4, t.V5)
}

func (t T7[E0, E1, E2, E3, E4, E5, E6]) String() string {
	return fmt.Sprintf("(%v,%v,%v,%v,%v,%v,%v)", t.V0, t.V1, t.V2, t.V3, t.V4, t.V5, t.V6)
}

func (t T8[E0, E1, E2, E3, E4, E5, E6, E7]) String() string {
	return fmt.Sprintf("(%v,%v,%v,%v,%v,%v,%v,%v)", t.V0, t.V1, t.V2, t.V3, t.V4, t.V5, t.V6, t.V7)
}

func NewT2[E0, E1 any](v0 E0, v1 E1) T2[E0, E1] {
	return T2[E0, E1]{v0, v1}
}

func NewT3[E0, E1, E2 any](v0 E0, v1 E1, v2 E2) T3[E0, E1, E2] {
	return T3[E0, E1, E2]{v0, v1, v2}
}

func NewT4[E0, E1, E2, E3 any](v0 E0, v1 E1, v2 E2, v3 E3) T4[E0, E1, E2, E3] {
	return T4[E0, E1, E2, E3]{v0, v1, v2, v3}
}

func NewT5[E0, E1, E2, E3, E4 any](v0 E0, v1 E1, v2 E2, v3 E3, v4 E4) T5[E0, E1, E2, E3, E4] {
	return T5[E0, E1, E2, E3, E4]{v0, v1, v2, v3, v4}
}

func NewT6[E0, E1, E2, E3, E4, E5 any](v0 E0, v1 E1, v2 E2, v3 E3, v4 E4, v5 E5) T6[E0, E1, E2, E3, E4, E5] {
	return T6[E0, E1, E2, E3, E4, E5]{v0, v1, v2, v3, v4, v5}
}

func NewT7[E0, E1, E2, E3, E4, E5, E6 any](v0 E0, v1 E1, v2 E2, v3 E3, v4 E4, v5 E5, v6 E6) T7[E0, E1, E2, E3, E4, E5, E6] {
	return T7[E0, E1, E2, E3, E4, E5, E6]{v0, v1, v2, v3, v4, v5, v6}
}

func NewT8[E0, E1, E2, E3, E4, E5, E6, E7 any](v0 E0, v1 E1, v2 E2, v3 E3, v4 E4, v5 E5, v6 E6, v7 E7) T8[E0, E1, E2, E3, E4, E5, E6, E7] {
	return T8[E0, E1, E2, E3, E4, E5, E6, E7]{v0, v1, v2, v3, v4, v5, v6, v7}
}
