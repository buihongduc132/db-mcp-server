#!/bin/bash

# Script to install dependencies for db-mcp-server
# This script will install Go, Make, Git, and other required dependencies

set -e  # Exit immediately if a command exits with a non-zero status

echo "Installing dependencies for db-mcp-server..."

# Update package lists
echo "Updating package lists..."
sudo apt-get update

# Install basic build tools
echo "Installing basic build tools..."
sudo apt-get install -y build-essential curl git

# Install Go 1.24
# Check if Go is already installed
if command -v go &> /dev/null; then
    GO_VERSION=$(go version | awk '{print $3}')
    echo "Go is already installed: $GO_VERSION"
    
    # Check if the installed version is at least 1.23
    if [[ "$GO_VERSION" < "go1.23" ]]; then
        echo "Installed Go version is older than required (1.23). Installing Go 1.24..."
        INSTALL_GO=true
    else
        echo "Installed Go version meets requirements. Skipping Go installation."
        INSTALL_GO=false
    fi
else
    echo "Go is not installed. Installing Go 1.24..."
    INSTALL_GO=true
fi

if [ "$INSTALL_GO" = true ]; then
    echo "Downloading and installing Go 1.24..."
    # Download and install Go 1.24
    GO_VERSION="1.24.1"
    GO_TAR="go${GO_VERSION}.linux-amd64.tar.gz"
    
    curl -LO "https://go.dev/dl/${GO_TAR}"
    sudo rm -rf /usr/local/go
    sudo tar -C /usr/local -xzf "${GO_TAR}"
    rm "${GO_TAR}"
    
    # Add Go to PATH if not already there
    if ! grep -q "export PATH=\$PATH:/usr/local/go/bin" ~/.bashrc; then
        echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.bashrc
        echo 'export PATH=$PATH:$HOME/go/bin' >> ~/.bashrc
    fi
    
    # Make Go available in the current shell
    export PATH=$PATH:/usr/local/go/bin
    export PATH=$PATH:$HOME/go/bin
    
    echo "Go $GO_VERSION has been installed."
fi

# Verify Go installation
echo "Verifying Go installation..."
go version

# Install golangci-lint (optional, for development)
echo "Installing golangci-lint..."
if ! command -v golangci-lint &> /dev/null; then
    curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/master/install.sh | sh -s -- -b $(go env GOPATH)/bin
    echo "golangci-lint installed."
else
    echo "golangci-lint is already installed."
fi

# Set up the project
echo "Setting up the project..."
go mod tidy
go mod download

echo "All dependencies have been installed successfully!"
echo "You can now build the project using: make build"
