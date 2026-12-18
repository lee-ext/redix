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
