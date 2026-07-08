package uuidv7

import guuid "github.com/google/uuid"

func New() (string, error) {
	id, err := guuid.NewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

func MustNew() string {
	s, err := New()
	if err != nil {
		panic(err)
	}
	return s
}
