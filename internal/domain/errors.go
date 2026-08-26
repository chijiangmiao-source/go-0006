package domain

import "fmt"

type Problem struct {
	Code   string `json:"code"`
	Field  string `json:"field,omitempty"`
	Detail string `json:"detail,omitempty"`
}

func (p Problem) Error() string {
	if p.Field == "" {
		return p.Code
	}
	return fmt.Sprintf("%s:%s", p.Code, p.Field)
}

func NewProblem(code, field, detail string) Problem {
	return Problem{Code: code, Field: field, Detail: detail}
}
