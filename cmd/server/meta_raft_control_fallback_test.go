package server

import "testing"

func TestMetaControlUsesActiveFilesOnlyOutsideRetirement(t *testing.T) {
	published := &metaPublishedFiles{}
	cases := []struct {
		name             string
		published        *metaPublishedFiles
		controlBootstrap bool
		path             string
		want             bool
	}{
		{name: "active control", published: published, path: "/v1/control", want: true},
		{name: "active data", published: published, path: "/data/object", want: true},
		{name: "retiring control", published: published, controlBootstrap: true, path: "/v1/control", want: false},
		{name: "retiring data keeps files route", published: published, controlBootstrap: true, path: "/data/object", want: true},
		{name: "no published generation", controlBootstrap: true, path: "/v1/control", want: false},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := metaControlUsesActiveFiles(test.published, test.controlBootstrap, test.path); got != test.want {
				t.Fatalf("metaControlUsesActiveFiles(%t,%t,%q)=%t want %t", test.published != nil, test.controlBootstrap, test.path, got, test.want)
			}
		})
	}
}
