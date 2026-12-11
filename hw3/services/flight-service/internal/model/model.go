package model

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	flightv1 "soa-hw3/gen/flight/v1"
)

var (
	ErrNotFound            = errors.New("not found")
	ErrInsufficientSeats   = errors.New("insufficient available seats")
	ErrFlightNotScheduled  = errors.New("flight is not scheduled")
	ErrReservationConflict = errors.New("reservation conflict for booking_id")
	ErrInvalidTransition   = errors.New("invalid reservation state transition")
	ErrInvalidArgument     = errors.New("invalid argument")
)

type FlightStatus string

const (
	FlightStatusScheduled FlightStatus = "SCHEDULED"
	FlightStatusDeparted  FlightStatus = "DEPARTED"
	FlightStatusCancelled FlightStatus = "CANCELLED"
	FlightStatusCompleted FlightStatus = "COMPLETED"
)

type ReservationStatus string

const (
	ReservationStatusActive   ReservationStatus = "ACTIVE"
	ReservationStatusReleased ReservationStatus = "RELEASED"
	ReservationStatusExpired  ReservationStatus = "EXPIRED"
)

type Flight struct {
	ID              uuid.UUID    `json:"id"`
	FlightNumber    string       `json:"flight_number"`
	AirlineCode     string       `json:"airline_code"`
	AirlineName     string       `json:"airline_name"`
	OriginIATA      string       `json:"origin_iata"`
	OriginCity      string       `json:"origin_city"`
	DestinationIATA string       `json:"destination_iata"`
	DestinationCity string       `json:"destination_city"`
	DepartureTime   time.Time    `json:"departure_time"`
	ArrivalTime     time.Time    `json:"arrival_time"`
	TotalSeats      int32        `json:"total_seats"`
	AvailableSeats  int32        `json:"available_seats"`
	PriceMinor      int64        `json:"price_minor"`
	Currency        string       `json:"currency"`
	Status          FlightStatus `json:"status"`
}

type SeatReservation struct {
	ID        uuid.UUID         `json:"id"`
	FlightID  uuid.UUID         `json:"flight_id"`
	BookingID uuid.UUID         `json:"booking_id"`
	SeatCount int32             `json:"seat_count"`
	Status    ReservationStatus `json:"status"`
	CreatedAt time.Time         `json:"created_at"`
	UpdatedAt time.Time         `json:"updated_at"`
}

type ReserveResult struct {
	Reservation     SeatReservation
	RemainingSeats  int32
	OriginIATA      string
	DestinationIATA string
	IdempotentHit   bool
}

type ReleaseResult struct {
	Reservation     SeatReservation
	RemainingSeats  int32
	FlightID        uuid.UUID
	OriginIATA      string
	DestinationIATA string
	IdempotentHit   bool
}

func (f Flight) ToProto() *flightv1.Flight {
	return &flightv1.Flight{
		Id:              f.ID.String(),
		FlightNumber:    f.FlightNumber,
		AirlineCode:     f.AirlineCode,
		AirlineName:     f.AirlineName,
		OriginIata:      f.OriginIATA,
		OriginCity:      f.OriginCity,
		DestinationIata: f.DestinationIATA,
		DestinationCity: f.DestinationCity,
		DepartureTime:   timestamppb.New(f.DepartureTime.UTC()),
		ArrivalTime:     timestamppb.New(f.ArrivalTime.UTC()),
		TotalSeats:      f.TotalSeats,
		AvailableSeats:  f.AvailableSeats,
		PriceMinor:      f.PriceMinor,
		Currency:        f.Currency,
		Status:          FlightStatusToProto(f.Status),
	}
}

func (r SeatReservation) ToProto() *flightv1.SeatReservation {
	return &flightv1.SeatReservation{
		Id:        r.ID.String(),
		FlightId:  r.FlightID.String(),
		BookingId: r.BookingID.String(),
		SeatCount: r.SeatCount,
		Status:    ReservationStatusToProto(r.Status),
		CreatedAt: timestamppb.New(r.CreatedAt.UTC()),
		UpdatedAt: timestamppb.New(r.UpdatedAt.UTC()),
	}
}

func FlightStatusToProto(s FlightStatus) flightv1.FlightStatus {
	switch s {
	case FlightStatusScheduled:
		return flightv1.FlightStatus_FLIGHT_STATUS_SCHEDULED
	case FlightStatusDeparted:
		return flightv1.FlightStatus_FLIGHT_STATUS_DEPARTED
	case FlightStatusCancelled:
		return flightv1.FlightStatus_FLIGHT_STATUS_CANCELLED
	case FlightStatusCompleted:
		return flightv1.FlightStatus_FLIGHT_STATUS_COMPLETED
	default:
		return flightv1.FlightStatus_FLIGHT_STATUS_UNSPECIFIED
	}
}

func FlightStatusFromProto(s flightv1.FlightStatus) (FlightStatus, error) {
	switch s {
	case flightv1.FlightStatus_FLIGHT_STATUS_SCHEDULED:
		return FlightStatusScheduled, nil
	case flightv1.FlightStatus_FLIGHT_STATUS_DEPARTED:
		return FlightStatusDeparted, nil
	case flightv1.FlightStatus_FLIGHT_STATUS_CANCELLED:
		return FlightStatusCancelled, nil
	case flightv1.FlightStatus_FLIGHT_STATUS_COMPLETED:
		return FlightStatusCompleted, nil
	default:
		return "", ErrInvalidArgument
	}
}

func ReservationStatusToProto(s ReservationStatus) flightv1.ReservationStatus {
	switch s {
	case ReservationStatusActive:
		return flightv1.ReservationStatus_RESERVATION_STATUS_ACTIVE
	case ReservationStatusReleased:
		return flightv1.ReservationStatus_RESERVATION_STATUS_RELEASED
	case ReservationStatusExpired:
		return flightv1.ReservationStatus_RESERVATION_STATUS_EXPIRED
	default:
		return flightv1.ReservationStatus_RESERVATION_STATUS_UNSPECIFIED
	}
}
