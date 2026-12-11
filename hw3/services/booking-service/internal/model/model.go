package model

import (
	"errors"
	"time"

	"github.com/google/uuid"

	flightv1 "soa-hw3/gen/flight/v1"
)

var (
	ErrNotFound         = errors.New("booking not found")
	ErrAlreadyCancelled = errors.New("booking is already cancelled")
	ErrInvalidInput     = errors.New("invalid input")
)

type BookingStatus string

const (
	BookingStatusConfirmed BookingStatus = "CONFIRMED"
	BookingStatusCancelled BookingStatus = "CANCELLED"
)

type Booking struct {
	ID              uuid.UUID     `json:"id"`
	UserID          string        `json:"user_id"`
	FlightID        uuid.UUID     `json:"flight_id"`
	PassengerName   string        `json:"passenger_name"`
	PassengerEmail  string        `json:"passenger_email"`
	SeatCount       int32         `json:"seat_count"`
	TotalPriceMinor int64         `json:"total_price_minor"`
	Currency        string        `json:"currency"`
	Status          BookingStatus `json:"status"`
	CreatedAt       time.Time     `json:"created_at"`
	UpdatedAt       time.Time     `json:"updated_at"`
}

type CreateBookingInput struct {
	UserID         string
	FlightID       uuid.UUID
	PassengerName  string
	PassengerEmail string
	SeatCount      int32
}

type UpdateFlightInput struct {
	PriceMinor *int64
	Status     *string
}

type FlightView struct {
	ID              string    `json:"id"`
	FlightNumber    string    `json:"flight_number"`
	AirlineCode     string    `json:"airline_code"`
	AirlineName     string    `json:"airline_name"`
	OriginIATA      string    `json:"origin_iata"`
	OriginCity      string    `json:"origin_city"`
	DestinationIATA string    `json:"destination_iata"`
	DestinationCity string    `json:"destination_city"`
	DepartureTime   time.Time `json:"departure_time"`
	ArrivalTime     time.Time `json:"arrival_time"`
	TotalSeats      int32     `json:"total_seats"`
	AvailableSeats  int32     `json:"available_seats"`
	PriceMinor      int64     `json:"price_minor"`
	Currency        string    `json:"currency"`
	Status          string    `json:"status"`
}

func FlightViewFromProto(f *flightv1.Flight) FlightView {
	if f == nil {
		return FlightView{}
	}
	var dep, arr time.Time
	if f.GetDepartureTime() != nil {
		dep = f.GetDepartureTime().AsTime().UTC()
	}
	if f.GetArrivalTime() != nil {
		arr = f.GetArrivalTime().AsTime().UTC()
	}
	return FlightView{
		ID:              f.GetId(),
		FlightNumber:    f.GetFlightNumber(),
		AirlineCode:     f.GetAirlineCode(),
		AirlineName:     f.GetAirlineName(),
		OriginIATA:      f.GetOriginIata(),
		OriginCity:      f.GetOriginCity(),
		DestinationIATA: f.GetDestinationIata(),
		DestinationCity: f.GetDestinationCity(),
		DepartureTime:   dep,
		ArrivalTime:     arr,
		TotalSeats:      f.GetTotalSeats(),
		AvailableSeats:  f.GetAvailableSeats(),
		PriceMinor:      f.GetPriceMinor(),
		Currency:        f.GetCurrency(),
		Status:          ProtoFlightStatusName(f.GetStatus()),
	}
}

func ProtoFlightStatusName(s flightv1.FlightStatus) string {
	switch s {
	case flightv1.FlightStatus_FLIGHT_STATUS_SCHEDULED:
		return "SCHEDULED"
	case flightv1.FlightStatus_FLIGHT_STATUS_DEPARTED:
		return "DEPARTED"
	case flightv1.FlightStatus_FLIGHT_STATUS_CANCELLED:
		return "CANCELLED"
	case flightv1.FlightStatus_FLIGHT_STATUS_COMPLETED:
		return "COMPLETED"
	default:
		return "UNSPECIFIED"
	}
}

func ParseProtoFlightStatus(raw string) (flightv1.FlightStatus, error) {
	switch raw {
	case "SCHEDULED":
		return flightv1.FlightStatus_FLIGHT_STATUS_SCHEDULED, nil
	case "DEPARTED":
		return flightv1.FlightStatus_FLIGHT_STATUS_DEPARTED, nil
	case "CANCELLED":
		return flightv1.FlightStatus_FLIGHT_STATUS_CANCELLED, nil
	case "COMPLETED":
		return flightv1.FlightStatus_FLIGHT_STATUS_COMPLETED, nil
	default:
		return flightv1.FlightStatus_FLIGHT_STATUS_UNSPECIFIED, ErrInvalidInput
	}
}
