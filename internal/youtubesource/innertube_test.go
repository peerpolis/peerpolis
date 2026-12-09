package youtubesource

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSearchYTMSongsPrefersOfficialATVAndFiltersUGC(t *testing.T) {
	fx := newFixture(t, true)
	ctx := context.Background()

	var seenClientName string
	var seenParams string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/youtubei/v1/search" {
			http.NotFound(w, r)
			return
		}
		seenClientName = r.Header.Get("X-YouTube-Client-Name")
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			seenParams, _ = body["params"].(string)
		}
		_ = json.NewEncoder(w).Encode(ytmSongsSearchFixture([]ytmSongFixture{
			{
				VideoID:       "UGCLive0001",
				Title:         "Midnight City",
				Artist:        "Fan Bootleg Channel",
				Duration:      "4:05",
				VideoType:     "MUSIC_VIDEO_TYPE_UGC",
				Album:         "Random Upload",
				AlbumBrowseID: "",
			},
			{
				VideoID:       "OMVOffic002",
				Title:         "Midnight City",
				Artist:        "M83",
				ArtistID:      "UC_m83_artist",
				Duration:      "4:04",
				VideoType:     "MUSIC_VIDEO_TYPE_OMV",
				Album:         "Hurry Up, We're Dreaming",
				AlbumBrowseID: "MPREb_HurryUp123",
			},
			{
				VideoID:       "ATVOffic003",
				Title:         "Midnight City",
				Artist:        "M83",
				ArtistID:      "UC_m83_artist",
				Duration:      "4:03",
				VideoType:     "MUSIC_VIDEO_TYPE_ATV",
				Album:         "Hurry Up, We're Dreaming",
				AlbumBrowseID: "MPREb_HurryUp123",
			},
		}))
	}))
	defer srv.Close()

	fx.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	res, err := fx.svc.Search(ctx, SearchRequest{
		Kind:       SearchKindTrack,
		Title:      "Midnight City",
		Artist:     "M83",
		Album:      "Hurry Up, We're Dreaming",
		DurationMS: 243_000,
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if seenClientName != "67" {
		t.Fatalf("X-YouTube-Client-Name = %q, want 67", seenClientName)
	}
	if seenParams != ytmSongsSearchParams {
		t.Fatalf("params = %q, want %q", seenParams, ytmSongsSearchParams)
	}
	if len(res.Candidates) != 2 {
		t.Fatalf("got %d candidates (%+v), want 2 official candidates with UGC filtered out", len(res.Candidates), res.Candidates)
	}
	if res.Candidates[0].VideoID != "ATVOffic003" || res.Candidates[0].VideoType != VideoTypeATV || !res.Candidates[0].OfficialAlbum {
		t.Fatalf("top candidate = %+v, want ATVOffic003 (atv, OfficialAlbum=true)", res.Candidates[0])
	}
	if res.Candidates[1].VideoID != "OMVOffic002" || res.Candidates[1].VideoType != VideoTypeOMV {
		t.Fatalf("second candidate = %+v, want OMVOffic002 (omv)", res.Candidates[1])
	}

	// IncludeUnofficial=true retains UGC candidates alongside official ones.
	resAll, err := fx.svc.Search(ctx, SearchRequest{
		Kind:              SearchKindTrack,
		Title:             "Midnight City",
		Artist:            "Fan Bootleg Channel",
		IncludeUnofficial: true,
		Limit:             10,
	})
	if err != nil {
		t.Fatalf("Search IncludeUnofficial: %v", err)
	}
	if len(resAll.Candidates) == 0 || resAll.Candidates[0].VideoID != "UGCLive0001" {
		t.Fatalf("expected UGCLive0001 when IncludeUnofficial=true and artist matches, got %+v", resAll.Candidates)
	}
}

func TestScoreCandidateWithConfigRejectsUnofficialLiveUnlessRequested(t *testing.T) {
	liveBootleg := Candidate{
		VideoID:         "LiveBoot001",
		Title:           "Midnight City (Live at Wembley 2012)",
		Artist:          "M83",
		DurationMS:      243_000,
		IsOfficialMusic: false,
		VideoType:       VideoTypeUGC,
	}
	studioATV := Candidate{
		VideoID:         "StudioAtv01",
		Title:           "Midnight City",
		Artist:          "M83",
		Album:           "Hurry Up, We're Dreaming",
		DurationMS:      243_000,
		IsOfficialMusic: true,
		VideoType:       VideoTypeATV,
		OfficialAlbum:   true,
	}

	studioReq := SearchRequest{
		Kind:       SearchKindTrack,
		Title:      "Midnight City",
		Artist:     "M83",
		DurationMS: 243_000,
	}
	if s, ok := ScoreCandidateWithConfig(studioReq, liveBootleg, true, true); ok {
		t.Fatalf("expected unofficial live bootleg rejected for studio request, got score=%.1f", s)
	}
	if s, ok := ScoreCandidateWithConfig(studioReq, studioATV, true, true); !ok || s < 90 {
		t.Fatalf("expected official studio ATV high score, got score=%.1f ok=%v", s, ok)
	}

	// Explicit live request retains live recording.
	liveReq := SearchRequest{
		Kind:       SearchKindTrack,
		Title:      "Midnight City (Live at Wembley)",
		Artist:     "M83",
		DurationMS: 243_000,
	}
	if s, ok := ScoreCandidateWithConfig(liveReq, liveBootleg, true, true); !ok || s <= 0 {
		t.Fatalf("expected live candidate accepted when live version explicitly requested, got score=%.1f ok=%v", s, ok)
	}
}

func TestSearchYTMAlbumAndBrowseAlbumTracklist(t *testing.T) {
	fx := newFixture(t, true)
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/youtubei/v1/search":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"contents": map[string]any{
					"tabbedSearchResultsRenderer": map[string]any{
						"tabs": []any{
							map[string]any{
								"tabRenderer": map[string]any{
									"content": map[string]any{
										"sectionListRenderer": map[string]any{
											"contents": []any{
												map[string]any{
													"musicShelfRenderer": map[string]any{
														"contents": []any{
															map[string]any{
																"musicResponsiveListItemRenderer": map[string]any{
																	"flexColumns": []any{
																		flexColRuns([]map[string]any{{"text": "Hurry Up, We're Dreaming"}}),
																		flexColRuns([]map[string]any{
																			{"text": "Album"},
																			{"text": " • "},
																			{
																				"text": "M83",
																				"navigationEndpoint": map[string]any{
																					"browseEndpoint": map[string]any{"browseId": "UC_m83"},
																				},
																			},
																			{"text": " • "},
																			{"text": "2011"},
																		}),
																	},
																	"navigationEndpoint": map[string]any{
																		"browseEndpoint": map[string]any{
																			"browseId": "MPREb_HurryUp123",
																			"browseEndpointContextSupportedConfigs": map[string]any{
																				"browseEndpointContextMusicConfig": map[string]any{"pageType": "MUSIC_PAGE_TYPE_ALBUM"},
																			},
																		},
																	},
																	"overlay": map[string]any{
																		"musicItemThumbnailOverlayRenderer": map[string]any{
																			"content": map[string]any{
																				"musicPlayButtonRenderer": map[string]any{
																					"playNavigationEndpoint": map[string]any{
																						"watchPlaylistEndpoint": map[string]any{"playlistId": "OLAK5uy_hurryup99"},
																					},
																				},
																			},
																		},
																	},
																},
															},
														},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			})
		case "/youtubei/v1/browse":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"contents": map[string]any{
					"twoColumnBrowseResultsRenderer": map[string]any{
						"tabs": []any{
							map[string]any{
								"tabRenderer": map[string]any{
									"content": map[string]any{
										"sectionListRenderer": map[string]any{
											"contents": []any{
												map[string]any{
													"musicResponsiveHeaderRenderer": map[string]any{
														"title": map[string]any{"runs": []any{map[string]any{"text": "Hurry Up, We're Dreaming"}}},
														"subtitle": map[string]any{
															"runs": []any{
																map[string]any{"text": "Album"},
																map[string]any{"text": " • "},
																map[string]any{"text": "2011"},
															},
														},
														"straplineTextOne": map[string]any{"runs": []any{map[string]any{"text": "M83"}}},
													},
												},
											},
										},
									},
								},
							},
						},
						"secondaryContents": map[string]any{
							"sectionListRenderer": map[string]any{
								"contents": []any{
									map[string]any{
										"musicShelfRenderer": map[string]any{
											"contents": []any{
												ytmAlbumTrackRow("TrackOne111", "Intro", "M83", 1, "5:22"),
												ytmAlbumTrackRow("TrackTwo222", "Midnight City", "M83", 2, "4:03"),
											},
										},
									},
								},
							},
						},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	fx.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	albumSearch, err := fx.svc.Search(ctx, SearchRequest{
		Kind:   SearchKindAlbum,
		Album:  "Hurry Up, We're Dreaming",
		Artist: "M83",
		Limit:  5,
	})
	if err != nil {
		t.Fatalf("Search(Album): %v", err)
	}
	if len(albumSearch.Candidates) != 1 || albumSearch.Candidates[0].AlbumID != "MPREb_HurryUp123" || !albumSearch.Candidates[0].OfficialAlbum {
		t.Fatalf("unexpected album search candidates: %+v", albumSearch.Candidates)
	}

	album, err := fx.svc.GetAlbum(ctx, "MPREb_HurryUp123")
	if err != nil {
		t.Fatalf("GetAlbum(MPREb_HurryUp123): %v", err)
	}
	if album.Title != "Hurry Up, We're Dreaming" || album.Artist != "M83" || album.Year != 2011 || len(album.Tracks) != 2 {
		t.Fatalf("unexpected album browse result: %+v", album)
	}
	if album.Tracks[0].VideoID != "TrackOne111" || album.Tracks[1].VideoID != "TrackTwo222" {
		t.Fatalf("unexpected tracks: %+v", album.Tracks)
	}
	if album.Tracks[1].VideoType != VideoTypeATV || !album.Tracks[1].OfficialAlbum || album.Tracks[1].DurationMS != 243_000 {
		t.Fatalf("track metadata mismatch: %+v", album.Tracks[1])
	}
}

func TestSearchFallsBackToYtDlpWhenInnerTubeUnavailable(t *testing.T) {
	fx := newFixture(t, true)
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream overloaded", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	fx.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	res, err := fx.svc.Search(ctx, SearchRequest{
		Kind:       SearchKindTrack,
		Title:      "Midnight Echoes",
		Artist:     "The Nighthawks",
		DurationMS: 210_000,
		Limit:      5,
	})
	if err != nil {
		t.Fatalf("expected yt-dlp fallback to succeed when InnerTube 503s: %v", err)
	}
	if len(res.Candidates) == 0 {
		t.Fatalf("expected fallback candidates from fake yt-dlp, got 0")
	}
}

type ytmSongFixture struct {
	VideoID       string
	Title         string
	Artist        string
	ArtistID      string
	Duration      string
	VideoType     string
	Album         string
	AlbumBrowseID string
}

func ytmSongsSearchFixture(songs []ytmSongFixture) map[string]any {
	rows := make([]any, 0, len(songs))
	for _, s := range songs {
		metaRuns := []map[string]any{{"text": "Song"}, {"text": " • "}}
		if s.Artist != "" {
			ar := map[string]any{"text": s.Artist}
			if s.ArtistID != "" {
				ar["navigationEndpoint"] = map[string]any{
					"browseEndpoint": map[string]any{"browseId": s.ArtistID},
				}
			}
			metaRuns = append(metaRuns, ar)
		}
		if s.Album != "" {
			albRun := map[string]any{"text": s.Album}
			if s.AlbumBrowseID != "" {
				albRun["navigationEndpoint"] = map[string]any{
					"browseEndpoint": map[string]any{"browseId": s.AlbumBrowseID},
				}
			}
			metaRuns = append(metaRuns, map[string]any{"text": " • "}, albRun)
		}
		if s.Duration != "" {
			metaRuns = append(metaRuns, map[string]any{"text": " • "}, map[string]any{"text": s.Duration})
		}

		watchEp := map[string]any{"videoId": s.VideoID}
		if s.VideoType != "" {
			watchEp["watchEndpointMusicConfig"] = map[string]any{"musicVideoType": s.VideoType}
		}

		rows = append(rows, map[string]any{
			"musicResponsiveListItemRenderer": map[string]any{
				"playlistItemData": map[string]any{"videoId": s.VideoID},
				"flexColumns": []any{
					flexColRuns([]map[string]any{{"text": s.Title}}),
					flexColRuns(metaRuns),
				},
				"overlay": map[string]any{
					"musicItemThumbnailOverlayRenderer": map[string]any{
						"content": map[string]any{
							"musicPlayButtonRenderer": map[string]any{
								"playNavigationEndpoint": map[string]any{
									"watchEndpoint": watchEp,
								},
							},
						},
					},
				},
			},
		})
	}
	return map[string]any{
		"contents": map[string]any{
			"tabbedSearchResultsRenderer": map[string]any{
				"tabs": []any{
					map[string]any{
						"tabRenderer": map[string]any{
							"content": map[string]any{
								"sectionListRenderer": map[string]any{
									"contents": []any{
										map[string]any{
											"musicShelfRenderer": map[string]any{"contents": rows},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

func ytmAlbumTrackRow(videoID, title, artist string, trackNo int, duration string) map[string]any {
	return map[string]any{
		"musicResponsiveListItemRenderer": map[string]any{
			"playlistItemData": map[string]any{"videoId": videoID},
			"indexColumn": map[string]any{
				"text": map[string]any{"runs": []any{map[string]any{"text": strings.TrimSpace(string(rune('0' + trackNo)))}}},
			},
			"flexColumns": []any{
				flexColRuns([]map[string]any{{"text": title}}),
				flexColRuns([]map[string]any{{"text": artist}}),
			},
			"fixedColumns": []any{
				map[string]any{
					"musicResponsiveListItemFixedColumnRenderer": map[string]any{
						"text": map[string]any{"runs": []any{map[string]any{"text": duration}}},
					},
				},
			},
			"overlay": map[string]any{
				"musicItemThumbnailOverlayRenderer": map[string]any{
					"content": map[string]any{
						"musicPlayButtonRenderer": map[string]any{
							"playNavigationEndpoint": map[string]any{
								"watchEndpoint": map[string]any{
									"videoId": videoID,
									"watchEndpointMusicConfig": map[string]any{
										"musicVideoType": "MUSIC_VIDEO_TYPE_ATV",
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

func flexColRuns(runs []map[string]any) map[string]any {
	return map[string]any{
		"musicResponsiveListItemFlexColumnRenderer": map[string]any{
			"text": map[string]any{"runs": runs},
		},
	}
}
